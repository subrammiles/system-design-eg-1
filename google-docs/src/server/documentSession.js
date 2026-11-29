// Live collaboration session for ONE document on its owner server.
//
// In memory (fast):      current text + version, recent op history, recent operation_ids,
//                        connected editors and their cursors (presence)
// Durable (truth):       every accepted op in PostgreSQL (fenced by owner epoch), periodic snapshots
//
// Operation pipeline (strictly one at a time per document -> a single total order):
//   authorize -> rate limit -> dedupe operation_id -> rebase from base_version (OT)
//   -> persist as next sequence (fenced) -> apply in memory -> ACK sender -> broadcast to others
//
// The ACK is sent only after the op is durable: an acknowledged edit survives a server crash.
import { randomUUID } from 'node:crypto';
import { OtDocument } from '../ot/otServer.js';
import { TextOperation } from '../ot/textOperation.js';
import { FencedError } from './repo.js';

const WRITE_ROLES = new Set(['OWNER', 'EDITOR']);
const COLORS = ['#4285F4', '#DB4437', '#F4B400', '#0F9D58', '#AB47BC', '#00ACC1', '#FF7043', '#9E9D24'];

export class SessionError extends Error {
  constructor(code, message, extra = {}) {
    super(message);
    Object.assign(this, { code, extra });
  }
}

export class DocumentSession {
  static async load({ repo, documentId, epoch, config, onClosed }) {
    const doc = await repo.getDocument(documentId);
    const ownerEpoch = epoch ?? doc.owner_epoch;
    const snap = await repo.latestSnapshot(documentId, doc.current_sequence);
    const tail = await repo.opsRange(documentId, snap.sequence + 1, doc.current_sequence);
    // Rebuild: snapshot + ops after it (never replay from zero).
    const ot = new OtDocument(snap.content, snap.sequence, []);
    for (const row of tail) ot.commit(TextOperation.fromJSON(row.operation), config.session.historyInMemory);
    const s = new DocumentSession({ repo, documentId, epoch: ownerEpoch, ot, config, onClosed });
    for (const row of tail) s.rememberOpId(row.operation_id, row.sequence);
    s.lastSnapshotSeq = snap.sequence;
    s.loadedFrom = { snapshot_sequence: snap.sequence, replayed_ops: tail.length };
    return s;
  }

  constructor({ repo, documentId, epoch, ot, config, onClosed }) {
    Object.assign(this, { repo, documentId, epoch, ot, config, onClosed });
    this.conns = new Map();      // connectionId -> {ws, userId, name, role, clientId, color, cursor, selection, bucket}
    this.recentOpIds = new Map(); // operation_id -> sequence (bounded LRU)
    this.chain = Promise.resolve();
    this.closed = false;
    this.idleTimer = null;
    this.lastSnapshotSeq = 0;
  }

  rememberOpId(id, seq) {
    this.recentOpIds.set(id, seq);
    if (this.recentOpIds.size > 10_000) this.recentOpIds.delete(this.recentOpIds.keys().next().value);
  }

  send(ws, msg) {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(msg));
  }

  broadcast(msg, exceptConnId) {
    for (const [id, c] of this.conns) if (id !== exceptConnId) this.send(c.ws, msg);
  }

  /** Serialize everything that touches document state. */
  enqueue(fn) {
    const run = this.chain.then(fn);
    this.chain = run.catch(() => {});
    return run;
  }

  // ---------------------------------------------------------------- membership & presence

  async join(ws, { connId, userId, name, role, clientId, lastKnownSequence }) {
    return this.enqueue(async () => {
      if (this.closed) throw new SessionError('SESSION_CLOSED', 'session moved, reconnect');
      clearTimeout(this.idleTimer);
      const color = COLORS[this.conns.size % COLORS.length];
      this.conns.set(connId, { ws, userId, name, role, clientId, color, cursor: null, selection: null, tokens: 0, refill: Date.now() });

      // Catch-up: ops since last_known_sequence if we still have them, otherwise full content.
      let payload;
      const v = this.ot.version;
      const known = Number.isInteger(lastKnownSequence) ? lastKnownSequence : null;
      if (known !== null && known >= 0 && known <= v && known >= this.ot.historyStart) {
        payload = {
          mode: 'operations',
          operations: this.ot.history.filter((h) => h.seq > known).map((h) => ({ server_sequence: h.seq, operation: h.op.toJSON() })),
        };
      } else if (known !== null && known >= 0 && known <= v) {
        // Older than the in-memory window: the durable op log still has them. A rejoining client
        // needs OPS (not a snapshot) to rebase the local edits it made while offline.
        const rows = await this.repo.opsRange(this.documentId, known + 1, v);
        payload = { mode: 'operations', operations: rows.map((r) => ({ server_sequence: r.sequence, operation: r.operation, operation_id: r.operation_id })) };
      } else {
        payload = { mode: 'snapshot', content: this.ot.content };
      }
      // Include operation_ids so a reconnecting client can recognise its own acked-but-unconfirmed op.
      if (payload.mode === 'operations') {
        const idBySeq = new Map([...this.recentOpIds].map(([id, seq]) => [seq, id]));
        for (const o of payload.operations) o.operation_id ??= idBySeq.get(o.server_sequence);
      }
      this.send(ws, {
        type: 'JOINED',
        document_id: this.documentId,
        current_sequence: v,
        role,
        color,
        owner_epoch: this.epoch,
        ...payload,
        presence: [...this.conns.entries()].filter(([id]) => id !== connId).map(([, c]) => this.presenceOf(c)),
      });
      this.broadcast({ type: 'PRESENCE_BROADCAST', document_id: this.documentId, ...this.presenceOf(this.conns.get(connId)), status: 'JOINED' }, connId);
    });
  }

  presenceOf(c) {
    return { user_id: c.userId, client_id: c.clientId, name: c.name, color: c.color, cursor: c.cursor, selection: c.selection };
  }

  /** Cursor/selection: broadcast only, never persisted (losing one is harmless). */
  presence(connId, { cursor, selection }) {
    const c = this.conns.get(connId);
    if (!c) return;
    c.cursor = Number.isInteger(cursor) ? cursor : null;
    c.selection = selection && Number.isInteger(selection.start) && Number.isInteger(selection.end) ? selection : null;
    this.broadcast({ type: 'PRESENCE_BROADCAST', document_id: this.documentId, ...this.presenceOf(c), status: 'ACTIVE' }, connId);
  }

  leave(connId) {
    const c = this.conns.get(connId);
    if (!c) return;
    this.conns.delete(connId);
    this.broadcast({ type: 'PRESENCE_BROADCAST', document_id: this.documentId, user_id: c.userId, client_id: c.clientId, status: 'LEFT' });
    this.armIdle();
  }

  /** Nobody connected: unload after idleMs (hot -> cold), unless someone joins first. */
  armIdle() {
    if (this.conns.size || this.closed) return;
    clearTimeout(this.idleTimer);
    this.idleTimer = setTimeout(() => this.unload('idle').catch((e) => console.error('[session] unload', e.message)), this.config.session.idleMs);
  }

  /** Permission changed while connected (ACL is checked on every op, so revocation is immediate). */
  updateRole(userId, role) {
    for (const [, c] of this.conns) {
      if (c.userId !== userId) continue;
      if (!role) {
        this.send(c.ws, { type: 'ERROR', code: 'ACCESS_REVOKED', error: 'your access to this document was removed' });
        c.ws.close(4003, 'access revoked');
      } else {
        c.role = role;
        this.send(c.ws, { type: 'ROLE_CHANGED', role });
      }
    }
  }

  // ---------------------------------------------------------------- operations

  allow(c) {
    const rate = this.config.session.opsPerSecond;
    const now = Date.now();
    c.tokens = Math.min(rate * 2, c.tokens + ((now - c.refill) / 1000) * rate);
    c.refill = now;
    if (c.tokens < 1) return false;
    c.tokens -= 1;
    return true;
  }

  submit(connId, msg) {
    return this.enqueue(() => this.process(connId, msg));
  }

  async process(connId, { operation_id: operationId, base_version: baseVersion, operation }) {
    const c = this.conns.get(connId);
    if (!c) return;
    const reject = (code, error, extra = {}) => this.send(c.ws, { type: 'ERROR', code, error, operation_id: operationId, ...extra });

    if (this.closed) return reject('SESSION_CLOSED', 'session moved, reconnect');
    if (!WRITE_ROLES.has(c.role)) return reject('READ_ONLY', `role ${c.role} cannot edit`);
    if (typeof operationId !== 'string' || operationId.length > 100) return reject('BAD_OPERATION_ID', 'operation_id required');
    if (!this.allow(c)) return reject('RATE_LIMITED', 'too many operations', { retryable: true });

    // Idempotency: a retry of an op we already accepted gets the original ACK, not a second insert.
    let dupSeq = this.recentOpIds.get(operationId) ?? null;
    if (dupSeq === null && baseVersion < this.ot.historyStart) dupSeq = await this.repo.findOperation(this.documentId, operationId);
    if (dupSeq !== null) {
      return this.send(c.ws, { type: 'OPERATION_ACCEPTED', document_id: this.documentId, operation_id: operationId, server_sequence: dupSeq, duplicate: true });
    }

    let rebased;
    try {
      const op = TextOperation.fromJSON(operation);
      let older;
      if (Number.isInteger(baseVersion) && baseVersion >= 0 && baseVersion < this.ot.historyStart) {
        const rows = await this.repo.opsRange(this.documentId, baseVersion + 1, this.ot.version);
        older = () => rows.map((r) => ({ seq: r.sequence, op: TextOperation.fromJSON(r.operation) }));
      }
      rebased = this.ot.rebase(op, baseVersion, older);
      if (rebased.targetLength > this.config.session.maxDocChars) return reject('DOC_TOO_LARGE', 'document size limit reached');
    } catch (err) {
      return reject('INVALID_OPERATION', err.message);
    }
    // Note: an op fully cancelled by concurrent edits (deleting text someone already deleted)
    // still gets a sequence, so every client's state machine advances consistently.
    const seq = this.ot.version + 1;
    try {
      await this.repo.persistOperation(this.documentId, this.epoch, seq, {
        operationId, userId: c.userId, clientId: c.clientId, baseVersion, operation: rebased.toJSON(),
      });
    } catch (err) {
      if (err instanceof FencedError) {
        await this.abandon('ownership lost (fenced)');
        return undefined;
      }
      if (err.code === '23505') { // unique(document_id, operation_id): accepted earlier (e.g. before a failover)
        const existing = await this.repo.findOperation(this.documentId, operationId);
        if (existing) return this.send(c.ws, { type: 'OPERATION_ACCEPTED', document_id: this.documentId, operation_id: operationId, server_sequence: existing, duplicate: true });
      }
      return reject('PERSIST_FAILED', 'could not save the operation, retry', { retryable: true });
    }

    this.ot.commit(rebased, this.config.session.historyInMemory);
    this.rememberOpId(operationId, seq);
    this.send(c.ws, { type: 'OPERATION_ACCEPTED', document_id: this.documentId, operation_id: operationId, server_sequence: seq });
    this.broadcast({
      type: 'REMOTE_OPERATION', document_id: this.documentId, operation_id: operationId, server_sequence: seq,
      user_id: c.userId, client_id: c.clientId, operation: rebased.toJSON(),
    }, connId);
    this.maybeSnapshot();
    return undefined;
  }

  /** Server-originated edit (version restore). Goes through the same pipeline and order. */
  applySystemOperation(userId, buildOp) {
    return this.enqueue(async () => {
      if (this.closed) throw new SessionError('SESSION_CLOSED', 'session moved');
      const op = buildOp(this.ot.content);
      const seq = this.ot.version + 1;
      const operationId = `system:${randomUUID()}`;
      await this.repo.persistOperation(this.documentId, this.epoch, seq, {
        operationId, userId, clientId: 'server', baseVersion: this.ot.version, operation: op.toJSON(),
      });
      this.ot.commit(op, this.config.session.historyInMemory);
      this.rememberOpId(operationId, seq);
      this.broadcast({ type: 'REMOTE_OPERATION', document_id: this.documentId, operation_id: operationId, server_sequence: seq, user_id: userId, client_id: 'server', operation: op.toJSON() });
      this.maybeSnapshot();
      return { server_sequence: seq, operation_id: operationId };
    });
  }

  maybeSnapshot(force = false) {
    const due = this.ot.version - this.lastSnapshotSeq >= this.config.session.snapshotEvery;
    if (!(due || (force && this.ot.version > this.lastSnapshotSeq))) return Promise.resolve();
    const seq = this.ot.version;
    const content = this.ot.content;
    this.lastSnapshotSeq = seq;
    return this.repo.saveSnapshot(this.documentId, seq, content).catch((err) => {
      console.error(`[session ${this.documentId}] snapshot failed:`, err.message);
      this.lastSnapshotSeq = 0;
    });
  }

  // ---------------------------------------------------------------- lifecycle

  /** Lost ownership: stop immediately and send clients to the new owner. */
  async abandon(reason) {
    if (this.closed) return;
    this.closed = true;
    console.warn(`[session ${this.documentId}] abandoned: ${reason}`);
    for (const [, c] of this.conns) {
      this.send(c.ws, { type: 'ERROR', code: 'OWNER_CHANGED', error: reason, retryable: true });
      c.ws.close(4001, 'owner changed');
    }
    this.conns.clear();
    this.onClosed?.(this, { release: false });
  }

  /** Cold document (nobody editing) or graceful shutdown: snapshot, release, forget. */
  async unload(reason) {
    if (this.closed) return;
    if (reason === 'idle' && this.conns.size) return;
    await this.enqueue(async () => {
      this.closed = true;
      await this.maybeSnapshot(true);
      for (const [, c] of this.conns) c.ws.close(1012, 'server restarting');
      this.conns.clear();
    });
    this.onClosed?.(this, { release: true });
  }
}
