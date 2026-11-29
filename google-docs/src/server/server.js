// Collaboration server: REST (document service, permissions, versions) + WebSocket (live editing).
// Run several; each document is owned by exactly one of them at a time.
//
// REST
//   POST   /users                          {name}                 -> {user_id, token}
//   POST   /documents                      {title}
//   GET    /documents                                             my documents (owned + shared)
//   GET    /documents/:id                                         metadata, my role, collaboration_endpoint
//   PATCH  /documents/:id                  {title}
//   DELETE /documents/:id                                         (owner) soft delete
//   GET    /documents/:id/content                                 current text (live session or snapshot+replay)
//   GET    /documents/:id/operations?after=&limit=                accepted op log
//   POST   /documents/:id/permissions      {user_id, role}        (owner) share
//   GET    /documents/:id/permissions
//   DELETE /documents/:id/permissions/:userId                     (owner) revoke - live sessions updated instantly
//   POST   /documents/:id/versions         {name}                 named checkpoint at the current sequence
//   GET    /documents/:id/versions
//   GET    /documents/:id/versions/:vid                           content at that version
//   POST   /documents/:id/restore          {version_id}           creates a NEW revision (history kept)
//   GET    /me/notifications
//
// WebSocket  ws://host/collab?token=...
//   client: JOIN_DOCUMENT {document_id, last_known_sequence?, client_id}
//           OPERATION {operation_id, base_version, operation}
//           PRESENCE_UPDATE {cursor, selection?}       SYNC_REQUEST {last_known_sequence}      LEAVE_DOCUMENT
//   server: JOINED, OPERATION_ACCEPTED, REMOTE_OPERATION, PRESENCE_BROADCAST, SYNC_RESPONSE,
//           REDIRECT {endpoint} (another server owns the document), ROLE_CHANGED, ERROR
import http from 'node:http';
import { randomBytes, randomUUID } from 'node:crypto';
import express from 'express';
import { WebSocketServer } from 'ws';
import { issueToken, verifyToken } from '../shared/auth.js';
import { config } from '../shared/config.js';
import { createPg, createRedis, retry } from '../shared/clients.js';
import { TextOperation } from '../ot/textOperation.js';
import { DocumentSession } from './documentSession.js';
import { Ownership } from './ownership.js';
import { Repo } from './repo.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const subscriber = createRedis('redis-sub');
const repo = new Repo(pool);
const ownership = new Ownership({
  redis, repo, serverId: config.serverId, leaseMs: config.ownership.leaseMs,
  publicWsUrl: config.publicWsUrl, publicHttpUrl: config.publicHttpUrl,
});
await ownership.heartbeat();

/** documentId -> DocumentSession (only for documents this server owns) */
const sessions = new Map();
/** documentId -> Promise<DocumentSession> while loading (concurrent joins share one load) */
const loading = new Map();

class HttpError extends Error {
  constructor(status, code, message, extra = {}) {
    super(message);
    Object.assign(this, { status, code, extra });
  }
}

/**
 * Get the live session if this server owns (or can take) the document.
 * @returns {Promise<{session: DocumentSession} | {redirect: object}>}
 */
async function openSession(documentId) {
  const existing = sessions.get(documentId);
  if (existing && !existing.closed) return { session: existing };
  if (loading.has(documentId)) return { session: await loading.get(documentId) };

  const lease = await ownership.acquire(documentId);
  if (!lease.owned) {
    if (lease.missing) throw new HttpError(404, 'NOT_FOUND', 'document not found');
    if (lease.owner) return { redirect: lease.owner };
    throw new HttpError(503, 'OWNER_UNKNOWN', 'document owner unavailable, retry');
  }
  const p = DocumentSession.load({
    repo, documentId, epoch: lease.epoch, config,
    onClosed: (s, { release }) => {
      if (sessions.get(documentId) === s) sessions.delete(documentId);
      if (release) ownership.release(documentId).catch(() => {});
    },
  });
  loading.set(documentId, p);
  try {
    const session = await p;
    sessions.set(documentId, session);
    console.log(`[${config.serverId}] owner of ${documentId} (epoch ${session.epoch}, loaded snapshot@${session.loadedFrom.snapshot_sequence} + ${session.loadedFrom.replayed_ops} ops)`);
    return { session };
  } catch (err) {
    await ownership.release(documentId).catch(() => {});
    throw err;
  } finally {
    loading.delete(documentId);
  }
}

// Keep leases alive; a failed renewal means someone else took over -> stop writing at once.
setInterval(async () => {
  await ownership.heartbeat().catch(() => {});
  for (const [id, s] of sessions) {
    const ok = await ownership.renew(id).catch(() => false);
    if (!ok) await s.abandon('ownership lease lost');
  }
}, config.ownership.renewMs).unref();

// Permission changes from any server reach the owner's live session instantly.
await subscriber.subscribe('acl');
subscriber.on('message', (_ch, raw) => {
  const { document_id: documentId, user_id: userId, role } = JSON.parse(raw);
  sessions.get(documentId)?.updateRole(userId, role);
});

// ======================================================================== REST

const app = express();
app.use(express.json({ limit: '2mb' }));
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);

app.get('/health', (_req, res) => res.json({ server: config.serverId, documents: sessions.size }));

function auth(req, _res, next) {
  req.userId = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
  if (!req.userId) return next(new HttpError(401, 'UNAUTHORIZED', 'valid token required'));
  next();
}

const RANK = { VIEWER: 1, COMMENTER: 2, EDITOR: 3, OWNER: 4 };
async function requireRole(documentId, userId, min) {
  const role = await repo.roleOf(documentId, userId);
  if (!role) throw new HttpError(404, 'NOT_FOUND', 'document not found'); // don't leak existence
  if (RANK[role] < RANK[min]) throw new HttpError(403, 'FORBIDDEN', `requires ${min}`);
  return role;
}

app.post('/users', wrap(async (req, res) => {
  const name = String(req.body?.name ?? '').trim();
  if (!name) throw new HttpError(400, 'BAD_NAME', 'name required');
  const userId = `u_${randomBytes(6).toString('hex')}`;
  await pool.query('INSERT INTO users (user_id, name) VALUES ($1, $2)', [userId, name]);
  res.status(201).json({ user_id: userId, name, token: issueToken(userId, config.authSecret) });
}));

app.post('/documents', auth, wrap(async (req, res) => {
  const title = String(req.body?.title ?? 'Untitled document').slice(0, 200);
  const id = `doc_${randomBytes(6).toString('hex')}`;
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    await c.query('INSERT INTO documents (document_id, owner_id, title) VALUES ($1, $2, $3)', [id, req.userId, title]);
    await c.query(`INSERT INTO document_permissions (document_id, user_id, role) VALUES ($1, $2, 'OWNER')`, [id, req.userId]);
    await c.query('COMMIT');
  } catch (e) {
    await c.query('ROLLBACK');
    throw e;
  } finally {
    c.release();
  }
  res.status(201).json({ document_id: id, title, owner_id: req.userId, current_sequence: 0, status: 'ACTIVE' });
}));

app.get('/documents', auth, wrap(async (req, res) => {
  const { rows } = await pool.query(
    `SELECT d.document_id, d.title, d.owner_id, p.role, d.current_sequence, d.updated_at
       FROM document_permissions p JOIN documents d USING (document_id)
      WHERE p.user_id = $1 AND d.status = 'ACTIVE' ORDER BY d.updated_at DESC`, [req.userId]);
  res.json(rows);
}));

app.get('/documents/:id', auth, wrap(async (req, res) => {
  const role = await requireRole(req.params.id, req.userId, 'VIEWER');
  const d = await repo.getDocument(req.params.id);
  // Where to collaborate: the current owner, or this server if nobody owns it yet.
  const owner = (await ownership.owner(req.params.id)) ?? { server_id: config.serverId, ws: config.publicWsUrl, http: config.publicHttpUrl };
  res.json({
    document_id: d.document_id, title: d.title, owner_id: d.owner_id, current_sequence: d.current_sequence,
    permission: role, collaboration_endpoint: `${owner.ws}/collab`, collaboration_server: owner.server_id,
  });
}));

app.patch('/documents/:id', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'EDITOR');
  const title = String(req.body?.title ?? '').slice(0, 200);
  if (!title) throw new HttpError(400, 'BAD_TITLE', 'title required');
  await pool.query('UPDATE documents SET title = $2, updated_at = now() WHERE document_id = $1', [req.params.id, title]);
  res.json({ document_id: req.params.id, title });
}));

app.delete('/documents/:id', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'OWNER');
  await pool.query(`UPDATE documents SET status = 'DELETED', updated_at = now() WHERE document_id = $1`, [req.params.id]);
  res.json({ document_id: req.params.id, status: 'DELETED' });
}));

app.get('/documents/:id/content', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'VIEWER');
  const s = sessions.get(req.params.id);
  if (s && !s.closed) return res.json({ content: s.ot.content, sequence: s.ot.version, source: 'live-session' });
  const d = await repo.getDocument(req.params.id);
  const r = await repo.contentAt(req.params.id, d.current_sequence);
  res.json({ content: r.content, sequence: d.current_sequence, source: `snapshot@${r.snapshot_sequence}+${r.replayed} ops` });
}));

app.get('/documents/:id/operations', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'VIEWER');
  const after = Number(req.query.after ?? 0);
  const limit = Math.min(Number(req.query.limit ?? 100), 1000);
  const { rows } = await pool.query(
    `SELECT sequence, operation_id, user_id, base_version, operation, owner_epoch, created_at FROM document_operations
      WHERE document_id = $1 AND sequence > $2 ORDER BY sequence LIMIT $3`, [req.params.id, after, limit]);
  res.json(rows.map((r) => ({ ...r, description: TextOperation.fromJSON(r.operation).describe() })));
}));

// ---- permissions (ACID in PostgreSQL; live sessions notified through Redis) ----
app.post('/documents/:id/permissions', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'OWNER');
  const { user_id: userId, role } = req.body ?? {};
  if (!['EDITOR', 'COMMENTER', 'VIEWER'].includes(role)) throw new HttpError(400, 'BAD_ROLE', 'role must be EDITOR, COMMENTER or VIEWER');
  const r = await pool.query(
    `INSERT INTO document_permissions (document_id, user_id, role) SELECT $1, $2, $3 WHERE EXISTS (SELECT 1 FROM users WHERE user_id = $2)
     ON CONFLICT (document_id, user_id) DO UPDATE SET role = EXCLUDED.role WHERE document_permissions.role <> 'OWNER'`,
    [req.params.id, userId, role]);
  if (!r.rowCount) throw new HttpError(400, 'CANNOT_SHARE', 'unknown user or cannot change the owner');
  await redis.publish('acl', JSON.stringify({ document_id: req.params.id, user_id: userId, role }));
  const d = await repo.getDocument(req.params.id);
  await redis.lpush(`notifications:${userId}`, JSON.stringify({ type: 'SHARED', document_id: req.params.id, title: d.title, role, at: Date.now() }));
  res.status(201).json({ document_id: req.params.id, user_id: userId, role });
}));

app.get('/documents/:id/permissions', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'VIEWER');
  const { rows } = await pool.query(
    `SELECT p.user_id, u.name, p.role FROM document_permissions p JOIN users u USING (user_id) WHERE p.document_id = $1 ORDER BY p.created_at`, [req.params.id]);
  res.json(rows);
}));

app.delete('/documents/:id/permissions/:userId', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'OWNER');
  const r = await pool.query(`DELETE FROM document_permissions WHERE document_id = $1 AND user_id = $2 AND role <> 'OWNER'`, [req.params.id, req.params.userId]);
  if (!r.rowCount) throw new HttpError(404, 'NOT_FOUND', 'no such (non-owner) permission');
  await redis.publish('acl', JSON.stringify({ document_id: req.params.id, user_id: req.params.userId, role: null }));
  res.json({ revoked: req.params.userId });
}));

app.get('/me/notifications', auth, wrap(async (req, res) =>
  res.json((await redis.lrange(`notifications:${req.userId}`, 0, 49)).map((x) => JSON.parse(x)))));

// ---- version history ----
app.post('/documents/:id/versions', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'EDITOR');
  const live = sessions.get(req.params.id);
  const seq = live && !live.closed ? live.ot.version : (await repo.getDocument(req.params.id)).current_sequence;
  const versionId = `ver_${randomBytes(6).toString('hex')}`;
  await pool.query('INSERT INTO document_versions (version_id, document_id, name, sequence, created_by) VALUES ($1, $2, $3, $4, $5)',
    [versionId, req.params.id, req.body?.name ?? null, seq, req.userId]);
  res.status(201).json({ version_id: versionId, name: req.body?.name ?? null, sequence: seq });
}));

app.get('/documents/:id/versions', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'VIEWER');
  res.json((await pool.query('SELECT * FROM document_versions WHERE document_id = $1 ORDER BY sequence DESC', [req.params.id])).rows);
}));

async function versionRow(documentId, versionId) {
  const v = (await pool.query('SELECT * FROM document_versions WHERE document_id = $1 AND version_id = $2', [documentId, versionId])).rows[0];
  if (!v) throw new HttpError(404, 'NOT_FOUND', 'version not found');
  return v;
}

app.get('/documents/:id/versions/:vid', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'VIEWER');
  const v = await versionRow(req.params.id, req.params.vid);
  const r = await repo.contentAt(req.params.id, v.sequence);
  res.json({ ...v, content: r.content, rebuilt_from: `snapshot@${r.snapshot_sequence}+${r.replayed} ops` });
}));

// Restore = a new edit (replace all text with the old content), sequenced by the owner like
// any other op. Versions after it are NOT erased.
app.post('/documents/:id/restore', auth, wrap(async (req, res) => {
  await requireRole(req.params.id, req.userId, 'EDITOR');
  const v = await versionRow(req.params.id, req.body?.version_id);
  const old = (await repo.contentAt(req.params.id, v.sequence)).content;
  const opened = await openSession(req.params.id);
  if (opened.redirect) return res.redirect(307, `${opened.redirect.http}${req.originalUrl}`);
  const r = await opened.session.applySystemOperation(req.userId, (current) =>
    new TextOperation().delete(current.length).insert(old));
  opened.session.armIdle(); // cold document: unload again after the idle timeout
  res.json({ restored_version: v.version_id, restored_sequence: v.sequence, ...r });
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ code: 'BAD_JSON', error: 'invalid JSON' });
  const status = err.status ?? 500;
  if (status >= 500) console.error('[http]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message, ...err.extra });
});

// ======================================================================== WebSocket

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: 1024 * 1024 });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  const userId = url.pathname === '/collab' ? verifyToken(url.searchParams.get('token'), config.authSecret) : null;
  if (!userId) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
    return socket.destroy();
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, userId));
});

wss.on('connection', (ws, userId) => {
  const connId = randomUUID();
  let session = null;
  let chain = Promise.resolve(); // process this socket's frames in order
  const send = (m) => ws.readyState === ws.OPEN && ws.send(JSON.stringify(m));

  async function handle(msg) {
    switch (msg.type) {
      case 'JOIN_DOCUMENT': {
        if (session) return send({ type: 'ERROR', code: 'ALREADY_JOINED' });
        const role = await repo.roleOf(msg.document_id, userId);
        if (!role) return send({ type: 'ERROR', code: 'NOT_FOUND', error: 'document not found' });
        const opened = await openSession(msg.document_id);
        if (opened.redirect) {
          send({ type: 'REDIRECT', document_id: msg.document_id, endpoint: `${opened.redirect.ws}/collab`, server: opened.redirect.server_id });
          return ws.close(4002, 'document owned by another server');
        }
        const name = (await pool.query('SELECT name FROM users WHERE user_id = $1', [userId])).rows[0]?.name ?? userId;
        session = opened.session;
        await session.join(ws, { connId, userId, name, role, clientId: msg.client_id ?? connId, lastKnownSequence: msg.last_known_sequence });
        return undefined;
      }
      case 'OPERATION':
        if (!session) return send({ type: 'ERROR', code: 'NOT_JOINED' });
        return session.submit(connId, msg);
      case 'PRESENCE_UPDATE':
        return session?.presence(connId, msg);
      case 'SYNC_REQUEST': {
        if (!session) return send({ type: 'ERROR', code: 'NOT_JOINED' });
        const from = Number(msg.last_known_sequence);
        const to = session.ot.version;
        const rows = from < to ? await repo.opsRange(session.documentId, from + 1, to) : [];
        return send({ type: 'SYNC_RESPONSE', document_id: session.documentId, from_sequence: from + 1, to_sequence: to,
          operations: rows.map((r) => ({ server_sequence: r.sequence, operation_id: r.operation_id, operation: r.operation })) });
      }
      case 'LEAVE_DOCUMENT':
        return ws.close(1000, 'left');
      default:
        return send({ type: 'ERROR', code: 'UNKNOWN_TYPE', error: `unknown message type ${msg.type}` });
    }
  }

  ws.on('message', (data) => {
    let msg;
    try {
      msg = JSON.parse(data);
    } catch {
      return send({ type: 'ERROR', code: 'BAD_JSON' });
    }
    chain = chain.then(() => handle(msg)).catch((err) => {
      send({ type: 'ERROR', code: err.code ?? 'FAILED', error: err.message, retryable: true });
      if (err.code === 'SESSION_CLOSED') ws.close(4001, 'owner changed');
    });
  });
  ws.on('close', () => session?.leave(connId));
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) ws.terminate();
    else {
      ws.isAlive = false;
      ws.ping();
    }
  }
}, 25_000).unref();

// Graceful shutdown: snapshot + release every document so another server can take over at once.
async function shutdown() {
  console.log(`[${config.serverId}] shutting down: releasing ${sessions.size} documents`);
  await Promise.all([...sessions.values()].map((s) => s.unload('shutdown').catch(() => {})));
  setTimeout(() => process.exit(0), 200);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

server.listen(config.port, () => console.log(`[${config.serverId}] listening on :${config.port} (${config.publicWsUrl})`));
