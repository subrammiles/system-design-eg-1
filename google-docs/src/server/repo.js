// PostgreSQL access for documents, permissions, operations, snapshots and versions.
import { replay } from '../ot/otServer.js';
import { withTx } from '../shared/clients.js';

export class FencedError extends Error {
  constructor() {
    super('ownership lost: another server owns this document now (epoch changed)');
    this.code = 'FENCED';
  }
}

export class Repo {
  constructor(pool) {
    this.pool = pool;
  }

  async roleOf(documentId, userId) {
    const { rows } = await this.pool.query(
      `SELECT p.role FROM document_permissions p JOIN documents d USING (document_id)
        WHERE p.document_id = $1 AND p.user_id = $2 AND d.status = 'ACTIVE'`, [documentId, userId]);
    return rows[0]?.role ?? null;
  }

  async getDocument(documentId) {
    return (await this.pool.query('SELECT * FROM documents WHERE document_id = $1', [documentId])).rows[0] ?? null;
  }

  /** New ownership generation: the returned epoch is this server's fencing token. */
  async takeOwnership(documentId, serverId) {
    const { rows } = await this.pool.query(
      `UPDATE documents SET owner_epoch = owner_epoch + 1, owner_server = $2 WHERE document_id = $1 AND status = 'ACTIVE'
       RETURNING owner_epoch, current_sequence`, [documentId, serverId]);
    return rows[0] ?? null;
  }

  async opsRange(documentId, fromSeq, toSeq) {
    const { rows } = await this.pool.query(
      `SELECT sequence, operation_id, user_id, operation FROM document_operations
        WHERE document_id = $1 AND sequence BETWEEN $2 AND $3 ORDER BY sequence`, [documentId, fromSeq, toSeq]);
    return rows;
  }

  async latestSnapshot(documentId, atOrBefore) {
    const { rows } = await this.pool.query(
      `SELECT sequence, content FROM document_snapshots WHERE document_id = $1 AND sequence <= $2
        ORDER BY sequence DESC LIMIT 1`, [documentId, atOrBefore]);
    return rows[0] ?? { sequence: 0, content: '' };
  }

  /** Document text at any sequence: nearest snapshot + replay of the ops after it. */
  async contentAt(documentId, sequence) {
    const snap = await this.latestSnapshot(documentId, sequence);
    const ops = await this.opsRange(documentId, snap.sequence + 1, sequence);
    if (snap.sequence + ops.length !== sequence) throw new Error(`operation history incomplete for ${documentId} up to ${sequence}`);
    return { content: replay(snap.content, ops), snapshot_sequence: snap.sequence, replayed: ops.length };
  }

  async findOperation(documentId, operationId) {
    const { rows } = await this.pool.query(
      'SELECT sequence FROM document_operations WHERE document_id = $1 AND operation_id = $2', [documentId, operationId]);
    return rows[0]?.sequence ?? null;
  }

  /**
   * Persist an accepted op as `sequence`, FENCED by the owner epoch: if another server has
   * taken ownership (epoch bumped) or the sequence moved, nothing is written.
   */
  async persistOperation(documentId, epoch, sequence, { operationId, userId, clientId, baseVersion, operation }) {
    return withTx(this.pool, async (c) => {
      const fence = await c.query(
        `UPDATE documents SET current_sequence = $3, updated_at = now()
          WHERE document_id = $1 AND owner_epoch = $2 AND current_sequence = $3 - 1`, [documentId, epoch, sequence]);
      if (!fence.rowCount) throw new FencedError();
      await c.query(
        `INSERT INTO document_operations (document_id, sequence, operation_id, user_id, client_id, base_version, operation, owner_epoch)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
        [documentId, sequence, operationId, userId, clientId ?? null, baseVersion, JSON.stringify(operation), epoch]);
    });
  }

  async saveSnapshot(documentId, sequence, content) {
    await this.pool.query(
      `INSERT INTO document_snapshots (document_id, sequence, content) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
      [documentId, sequence, content]);
  }
}
