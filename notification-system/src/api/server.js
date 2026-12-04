// Notification API: what other services call.
//
//   POST /notifications            { userId, template, data }  header Idempotency-Key (required)
//   GET  /notifications/:requestId  status of every channel
//   POST /campaigns                { template, tag, data }      fan-out runs in the scheduler
//   GET  /campaigns/:id
//   POST /users  PUT /users/:id/preferences  PUT /users/:id/quiet-hours
//   GET  /users/:id/inbox   POST /users/:id/inbox/:deliveryId/read   GET /users/:id/inbox/stream (SSE)
//   GET  /admin/stats   GET /admin/dlq   POST /admin/dlq/redrive   POST /admin/users/bulk
import { randomUUID } from 'node:crypto';
import express from 'express';
import { config, createPg, createRedis, retry } from '../shared/clients.js';
import { openCircuits } from '../shared/circuit.js';
import { createNotifications, enqueue } from '../shared/notify.js';
import { CHANNELS } from '../shared/plan.js';

const pg = createPg();
const redis = createRedis();
await retry('postgres', () => pg.query('SELECT 1'));

const app = express();
app.use(express.json());
const wrap = (fn) => (req, res, next) => fn(req, res).catch(next);
const validTz = (tz) => { try { new Intl.DateTimeFormat('en', { timeZone: tz }); return true; } catch { return false; } };

app.get('/health', (_req, res) => res.json({ status: 'ok' }));

// ---------------------------------------------------------------- sending
app.post('/notifications', wrap(async (req, res) => {
  const key = req.get('Idempotency-Key');
  const { userId, template: name, data = {} } = req.body ?? {};
  if (!key) return res.status(400).json({ error: 'Idempotency-Key header is required (retries must not send twice)' });
  const [{ rows: [user] }, { rows: [template] }] = await Promise.all([
    pg.query('SELECT * FROM users WHERE id = $1', [userId]),
    pg.query('SELECT * FROM templates WHERE name = $1', [name]),
  ]);
  if (!user) return res.status(404).json({ error: `unknown user ${userId}` });
  if (!template) return res.status(404).json({ error: `unknown template ${name}` });
  // The client's key is scoped to the caller's user, so two users can't collide.
  const [result] = await createNotifications(pg, redis, { users: [user], template, data, keyFor: () => `api:${userId}:${key}` });
  if (result.conflict) return res.status(422).json({ error: 'Idempotency-Key reused with a different request', requestId: result.requestId });
  if (result.duplicate) return res.status(200).json({ ...(await status(result.requestId)), duplicate: true });
  res.status(202).json({ requestId: result.requestId, duplicate: false, deliveries: result.deliveries });
}));

async function status(requestId) {
  const { rows: [request] } = await pg.query('SELECT * FROM requests WHERE id = $1', [requestId]);
  if (!request) return null;
  const { rows: deliveries } = await pg.query(
    `SELECT id, channel, lane, status, reason, attempts, provider, last_error, deliver_at, created_at, sent_at
     FROM deliveries WHERE request_id = $1 ORDER BY channel`, [requestId]);
  return { requestId, template: request.template, userId: request.user_id, deliveries };
}

app.get('/notifications/:id', wrap(async (req, res) => {
  const s = /^[0-9a-f-]{36}$/.test(req.params.id) ? await status(req.params.id) : null;
  if (!s) return res.status(404).json({ error: 'not found' });
  res.json(s);
}));

app.post('/campaigns', wrap(async (req, res) => {
  const { template, tag, data = {} } = req.body ?? {};
  const { rows: [t] } = await pg.query('SELECT category FROM templates WHERE name = $1', [template]);
  if (!t || !tag) return res.status(400).json({ error: 'known template and a tag are required' });
  const id = randomUUID();
  await pg.query('INSERT INTO campaigns (id, template, tag, data) VALUES ($1, $2, $3, $4)', [id, template, tag, data]);
  await redis.xadd('campaigns', '*', 'id', id);
  res.status(202).json({ campaignId: id });
}));

app.get('/campaigns/:id', wrap(async (req, res) => {
  const { rows: [c] } = await pg.query('SELECT * FROM campaigns WHERE id = $1', [req.params.id]);
  if (!c) return res.status(404).json({ error: 'not found' });
  const { rows } = await pg.query(
    `SELECT d.channel, d.status, d.reason, count(*)::int AS n FROM deliveries d JOIN requests r ON r.id = d.request_id
     WHERE r.campaign_id = $1 GROUP BY 1, 2, 3 ORDER BY 1, 2`, [c.id]);
  res.json({ ...c, deliveries: rows });
}));

// ---------------------------------------------------------------- users & preferences
app.post('/users', wrap(async (req, res) => {
  const { id, name, email = null, phone = null, pushToken = null, tz = 'UTC', tags = [] } = req.body ?? {};
  if (!id || !name || !validTz(tz)) return res.status(400).json({ error: 'id, name and a valid IANA tz are required' });
  await pg.query(
    `INSERT INTO users (id, name, email, phone, push_token, tz, tags) VALUES ($1, $2, $3, $4, $5, $6, $7)
     ON CONFLICT (id) DO UPDATE SET name = $2, email = $3, phone = $4, push_token = $5, tz = $6, tags = $7`,
    [id, name, email, phone, pushToken, tz, tags]);
  res.status(201).json({ id });
}));

app.put('/users/:id/preferences', wrap(async (req, res) => {
  const { channel, category, enabled } = req.body ?? {};
  if (!CHANNELS.includes(channel) || !['transactional', 'marketing', 'security'].includes(category) || typeof enabled !== 'boolean') {
    return res.status(400).json({ error: 'channel, category and enabled (boolean) are required' });
  }
  if (category === 'security' && !enabled) return res.status(400).json({ error: 'security notifications cannot be turned off' });
  await pg.query(
    `INSERT INTO preferences (user_id, channel, category, enabled) VALUES ($1, $2, $3, $4)
     ON CONFLICT (user_id, channel, category) DO UPDATE SET enabled = $4`, [req.params.id, channel, category, enabled]);
  res.json({ userId: req.params.id, channel, category, enabled });
}));

app.put('/users/:id/quiet-hours', wrap(async (req, res) => {
  const { start = null, end = null } = req.body ?? {};
  const hms = /^\d{2}:\d{2}(:\d{2})?$/;
  if ((start || end) && !(hms.test(start) && hms.test(end))) return res.status(400).json({ error: 'start and end as HH:MM[:SS], or both null' });
  const { rowCount } = await pg.query('UPDATE users SET quiet_start = $2, quiet_end = $3 WHERE id = $1', [req.params.id, start, end]);
  if (!rowCount) return res.status(404).json({ error: 'unknown user' });
  res.json({ userId: req.params.id, start, end });
}));

// ---------------------------------------------------------------- in-app inbox
app.get('/users/:id/inbox', wrap(async (req, res) => {
  const { rows } = await pg.query('SELECT * FROM inbox WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50', [req.params.id]);
  res.json({ unread: rows.filter((r) => !r.read_at).length, items: rows });
}));

app.post('/users/:id/inbox/:deliveryId/read', wrap(async (req, res) => {
  await pg.query('UPDATE inbox SET read_at = now() WHERE user_id = $1 AND delivery_id = $2 AND read_at IS NULL', [req.params.id, req.params.deliveryId]);
  res.json({ ok: true });
}));

// Real-time: Server-Sent Events. The worker publishes to inbox:{user}; any API instance holding
// that user's connection relays it. (Pub/sub is fire-and-forget: a client that was offline
// fetches the inbox when it reconnects.)
app.get('/users/:id/inbox/stream', (req, res) => {
  res.set({ 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
  res.flushHeaders();
  res.write(': connected\n\n');
  const sub = createRedis();
  sub.subscribe(`inbox:${req.params.id}`);
  sub.on('message', (_channel, msg) => res.write(`event: notification\ndata: ${msg}\n\n`));
  const ping = setInterval(() => res.write(': ping\n\n'), 15_000);
  res.on('close', () => { clearInterval(ping); sub.quit(); });
});

// ---------------------------------------------------------------- operations
app.get('/admin/stats', wrap(async (_req, res) => {
  const { rows } = await pg.query('SELECT lane, status, count(*)::int AS n FROM deliveries GROUP BY 1, 2 ORDER BY 1, 2');
  const backlog = {};
  for (const r of rows) if (['queued', 'sending', 'retrying'].includes(r.status)) backlog[r.lane] = (backlog[r.lane] ?? 0) + r.n;
  res.json({ backlog, byStatus: rows, openCircuits: await openCircuits(redis), delayed: await redis.zcard('delayed') });
}));

app.get('/admin/dlq', wrap(async (_req, res) => {
  const { rows } = await pg.query("SELECT id, request_id, user_id, channel, attempts, last_error, updated_at FROM deliveries WHERE status = 'failed' ORDER BY updated_at DESC LIMIT 100");
  res.json(rows);
}));

// After fixing the cause (provider back up, bad number corrected), put dead letters back in line.
app.post('/admin/dlq/redrive', wrap(async (req, res) => {
  const ids = req.body?.ids;
  const { rows } = await pg.query(
    `UPDATE deliveries SET status = 'queued', attempts = 0, sticky_provider = NULL, updated_at = now()
     WHERE status = 'failed' AND ($1::uuid[] IS NULL OR id = ANY($1)) RETURNING id, channel, lane, status`, [ids ?? null]);
  await enqueue(redis, rows);
  res.json({ redriven: rows.length });
}));

// Demo helper: create a segment of N synthetic users, some of whom opted out of marketing email.
app.post('/admin/users/bulk', wrap(async (req, res) => {
  const { count = 1000, tag, optOutEvery = 10 } = req.body ?? {};
  if (!tag) return res.status(400).json({ error: 'tag is required' });
  await pg.query(
    `INSERT INTO users (id, name, email, tags)
     SELECT $1 || '-' || lpad(i::text, 6, '0'), 'User ' || i, $1 || '-' || i || '@example.com', ARRAY[$1]
     FROM generate_series(1, $2::int) AS i ON CONFLICT DO NOTHING`, [tag, count]);
  await pg.query(
    `INSERT INTO preferences (user_id, channel, category, enabled)
     SELECT $1 || '-' || lpad(i::text, 6, '0'), 'email', 'marketing', false
     FROM generate_series($3::int, $2::int, $3::int) AS i ON CONFLICT DO NOTHING`, [tag, count, optOutEvery]);
  res.status(201).json({ tag, count, optedOutOfMarketingEmail: Math.floor(count / optOutEvery) });
}));

app.use((err, _req, res, _next) => {
  console.error('[api]', err);
  res.status(500).json({ error: err.message });
});

app.listen(config.port, () => console.log(`[api] listening on :${config.port}`));
