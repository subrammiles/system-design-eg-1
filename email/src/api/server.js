// Web / mobile API (HTTPS). Server-side mailbox state is the source of truth (IMAP-style):
// read/unread, labels and stars live here and every change is pushed to the user's other devices.
//
//   POST /users                      {username, name?, quota_bytes?} -> {address, token}
//   GET  /me                         address, quota usage
//   POST /attachments                raw body; X-Filename + Content-Type  (content-addressed, deduped)
//   GET  /attachments/:id
//   POST /messages/send              Idempotency-Key  {to, cc?, bcc?, subject, text?, html?, attachments?, reply_to_message_pk?}
//   GET  /threads?label=INBOX&limit=&before=        conversation list (latest first)
//   GET  /threads/:id                               messages in a conversation
//   GET  /messages/:pk                              full message + attachments + auth results
//   GET  /messages/:pk/deliveries                   per-recipient SMTP delivery status (sent mail)
//   POST /messages/:pk/read {read} | /star {starred} | /labels {add[], remove[]} | /archive | /trash
//   POST /messages/:pk/spam | /not-spam             user feedback trains the filter for that sender
//   GET  /labels   POST /labels {name}
//   GET  /search?q=from:bob has:attachment invoice
//   GET  /contacts?q=bo                             autocomplete
//   GET  /events                                    Server-Sent Events (new mail, updates)
import express from 'express';
import { verifyToken } from '../shared/auth.js';
import { BlobStore } from '../shared/blobStore.js';
import { createPg, createRedis, createS3, retry } from '../shared/clients.js';
import { config, key } from '../shared/config.js';
import { MailError, MailService } from '../shared/mailService.js';
import { parseSearch } from '../domain/mail.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');
const blobs = new BlobStore(createS3(), config.s3.bucket);
const mail = new MailService({ pool, redis, blobs, config });

const SYSTEM_LABELS = new Set(['INBOX', 'SENT', 'SPAM', 'TRASH']);
const app = express();
app.use(express.json({ limit: '2mb' }));
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);

app.get('/health', (_req, res) => res.json({ status: 'ok', domain: config.domain }));

async function auth(req, _res, next) {
  try {
    const token = (req.get('authorization') ?? '').replace(/^Bearer /i, '') || req.query.access_token;
    const userId = verifyToken(token, config.authSecret);
    req.user = userId ? await mail.userById(userId) : null;
    if (!req.user) throw new MailError(401, 'UNAUTHORIZED', 'valid token required');
    next();
  } catch (err) {
    next(err);
  }
}

async function ownMessage(userId, pk) {
  const row = (await pool.query('SELECT * FROM mailbox WHERE user_id = $1 AND message_pk = $2', [userId, pk])).rows[0];
  if (!row) throw new MailError(404, 'NOT_FOUND', 'message not found');
  return row;
}

async function updateEntry(user, pk, { add = [], remove = [], read, starred }) {
  await ownMessage(user.user_id, pk);
  const { rows } = await pool.query(
    `UPDATE mailbox SET
        labels = ARRAY(SELECT DISTINCT l FROM unnest(labels || $3::text[]) l WHERE l <> ALL($4::text[]) ORDER BY l),
        is_read = COALESCE($5, is_read), is_starred = COALESCE($6, is_starred)
      WHERE user_id = $1 AND message_pk = $2 RETURNING message_pk, labels, is_read, is_starred, thread_id`,
    [user.user_id, pk, add, remove, read ?? null, starred ?? null]);
  // Multi-device sync: the phone marks it read, the laptop updates instantly.
  await mail.notify(user.user_id, { type: 'UPDATED', ...rows[0] });
  return rows[0];
}

// ---------------------------------------------------------------- account

app.post('/users', wrap(async (req, res) => res.status(201).json(await mail.createUser(req.body ?? {}))));
app.get('/me', auth, wrap(async (req, res) => {
  const u = req.user;
  res.json({ user_id: u.user_id, address: u.address, name: u.name, quota_bytes: Number(u.quota_bytes), used_bytes: Number(u.used_bytes) });
}));

// ---------------------------------------------------------------- attachments

app.post('/attachments', auth, express.raw({ type: () => true, limit: config.limits.maxMessageBytes }), wrap(async (req, res) => {
  const filename = String(req.get('x-filename') ?? 'attachment').slice(0, 255);
  res.status(201).json(await mail.upload(req.user.user_id, { filename, contentType: req.get('content-type') ?? 'application/octet-stream', content: req.body }));
}));

app.get('/attachments/:id', auth, wrap(async (req, res) => {
  const a = (await pool.query(
    `SELECT a.*, b.s3_key FROM attachments a JOIN blobs b USING (sha256)
      JOIN mailbox mb ON mb.message_pk = a.message_pk AND mb.user_id = $2 WHERE a.attachment_id = $1`, [req.params.id, req.user.user_id])).rows[0];
  if (!a) throw new MailError(404, 'NOT_FOUND', 'attachment not found');
  res.set({ 'content-type': a.content_type, 'content-disposition': `attachment; filename="${a.filename.replace(/"/g, '')}"` });
  res.send(await blobs.get(a.s3_key));
}));

// ---------------------------------------------------------------- send

app.post('/messages/send', auth, wrap(async (req, res) => {
  const idem = req.get('idempotency-key');
  const k = idem && key(`idem:${req.user.user_id}:${idem}`);
  if (k) {
    if (!(await redis.set(k, 'pending', 'EX', 86400, 'NX'))) {
      const stored = await redis.get(k);
      if (stored === 'pending') throw new MailError(409, 'IN_PROGRESS', 'request with this Idempotency-Key in progress');
      return res.status(200).set('Idempotent-Replay', 'true').json(JSON.parse(stored));
    }
  }
  try {
    const r = await mail.send(req.user, req.body ?? {});
    if (k) await redis.set(k, JSON.stringify(r), 'EX', 86400);
    res.status(202).json(r);
  } catch (err) {
    if (k) await redis.del(k);
    throw err;
  }
}));

// ---------------------------------------------------------------- reading

app.get('/threads', auth, wrap(async (req, res) => {
  const label = String(req.query.label ?? 'INBOX').toUpperCase();
  const limit = Math.min(Number(req.query.limit ?? 25), 100);
  const { rows } = await pool.query(
    `SELECT t.thread_id, t.subject, max(mb.received_at) AS last_at, count(*)::int AS messages,
            count(*) FILTER (WHERE NOT mb.is_read)::int AS unread,
            bool_or(mb.is_starred) AS starred,
            (array_agg(m.snippet ORDER BY mb.received_at DESC))[1] AS snippet,
            (array_agg(m.from_address ORDER BY mb.received_at DESC))[1] AS last_from,
            array_agg(DISTINCT l) FILTER (WHERE l IS NOT NULL) AS labels
       FROM mailbox mb JOIN threads t USING (thread_id) JOIN messages m USING (message_pk)
       LEFT JOIN LATERAL unnest(mb.labels) l ON true
      WHERE mb.user_id = $1
        AND EXISTS (SELECT 1 FROM mailbox x WHERE x.user_id = $1 AND x.thread_id = t.thread_id AND $2 = ANY(x.labels))
        AND ($4::timestamptz IS NULL OR t.last_message_at < $4)
      GROUP BY t.thread_id ORDER BY last_at DESC LIMIT $3`,
    [req.user.user_id, label, limit, req.query.before ?? null]);
  res.json(rows);
}));

app.get('/threads/:id', auth, wrap(async (req, res) => {
  const { rows } = await pool.query(
    `SELECT m.message_pk, m.message_id, m.from_address, m.from_name, m.to_addresses, m.subject, m.snippet, m.body_text,
            m.has_attachments, m.sent_at, mb.labels, mb.is_read, mb.is_starred
       FROM mailbox mb JOIN messages m USING (message_pk) WHERE mb.user_id = $1 AND mb.thread_id = $2 ORDER BY m.sent_at, m.message_pk`,
    [req.user.user_id, req.params.id]);
  if (!rows.length) throw new MailError(404, 'NOT_FOUND', 'thread not found');
  res.json({ thread_id: Number(req.params.id), messages: rows });
}));

app.get('/messages/:pk', auth, wrap(async (req, res) => {
  const mb = await ownMessage(req.user.user_id, req.params.pk);
  const m = (await pool.query('SELECT * FROM messages WHERE message_pk = $1', [req.params.pk])).rows[0];
  const atts = (await pool.query('SELECT attachment_id, filename, content_type, size_bytes, sha256 FROM attachments WHERE message_pk = $1', [req.params.pk])).rows;
  const { search_vector: _sv, raw_key: _rk, ...rest } = m;
  res.json({ ...rest, labels: mb.labels, is_read: mb.is_read, is_starred: mb.is_starred, thread_id: mb.thread_id, attachments: atts });
}));

app.get('/messages/:pk/raw', auth, wrap(async (req, res) => {
  await ownMessage(req.user.user_id, req.params.pk);
  const m = (await pool.query('SELECT raw_key FROM messages WHERE message_pk = $1', [req.params.pk])).rows[0];
  res.type('message/rfc822').send(await blobs.get(m.raw_key));
}));

app.get('/messages/:pk/deliveries', auth, wrap(async (req, res) => {
  const { rows } = await pool.query(
    `SELECT recipient, domain, status, attempts, mx_host, last_response, next_attempt_at, delivered_at FROM deliveries
      WHERE message_pk = $1 AND sender_user_id = $2 ORDER BY delivery_id`, [req.params.pk, req.user.user_id]);
  res.json(rows);
}));

// ---------------------------------------------------------------- organizing

app.post('/messages/:pk/read', auth, wrap(async (req, res) => res.json(await updateEntry(req.user, req.params.pk, { read: req.body?.read !== false }))));
app.post('/messages/:pk/star', auth, wrap(async (req, res) => res.json(await updateEntry(req.user, req.params.pk, { starred: req.body?.starred !== false }))));
app.post('/messages/:pk/archive', auth, wrap(async (req, res) => res.json(await updateEntry(req.user, req.params.pk, { remove: ['INBOX'] }))));
app.post('/messages/:pk/trash', auth, wrap(async (req, res) => res.json(await updateEntry(req.user, req.params.pk, { add: ['TRASH'], remove: ['INBOX', 'SPAM'] }))));
app.post('/messages/:pk/labels', auth, wrap(async (req, res) => {
  const add = [].concat(req.body?.add ?? []).map((l) => String(l).toUpperCase());
  const remove = [].concat(req.body?.remove ?? []).map((l) => String(l).toUpperCase());
  const custom = (await pool.query('SELECT name FROM user_labels WHERE user_id = $1', [req.user.user_id])).rows.map((r) => r.name);
  for (const l of add) if (!SYSTEM_LABELS.has(l) && !custom.includes(l)) throw new MailError(400, 'UNKNOWN_LABEL', `create label ${l} first`);
  res.json(await updateEntry(req.user, req.params.pk, { add, remove }));
}));

async function feedback(user, pk, verdict) {
  const m = (await pool.query('SELECT from_address FROM messages WHERE message_pk = $1', [pk])).rows[0];
  await pool.query(
    `INSERT INTO sender_feedback (user_id, sender, verdict) VALUES ($1, $2, $3)
     ON CONFLICT (user_id, sender) DO UPDATE SET verdict = EXCLUDED.verdict`, [user.user_id, m.from_address, verdict]);
  return m.from_address;
}
app.post('/messages/:pk/spam', auth, wrap(async (req, res) => {
  const entry = await updateEntry(req.user, req.params.pk, { add: ['SPAM'], remove: ['INBOX'] });
  res.json({ ...entry, blocked_sender: await feedback(req.user, req.params.pk, 'BLOCK') });
}));
app.post('/messages/:pk/not-spam', auth, wrap(async (req, res) => {
  const entry = await updateEntry(req.user, req.params.pk, { add: ['INBOX'], remove: ['SPAM'] });
  res.json({ ...entry, allowed_sender: await feedback(req.user, req.params.pk, 'ALLOW') });
}));

app.get('/labels', auth, wrap(async (req, res) => {
  const custom = (await pool.query('SELECT name FROM user_labels WHERE user_id = $1 ORDER BY name', [req.user.user_id])).rows.map((r) => r.name);
  res.json({ system: [...SYSTEM_LABELS], custom });
}));
app.post('/labels', auth, wrap(async (req, res) => {
  const name = String(req.body?.name ?? '').trim().toUpperCase();
  if (!/^[A-Z0-9 _-]{1,40}$/.test(name) || SYSTEM_LABELS.has(name)) throw new MailError(400, 'BAD_LABEL', 'invalid label name');
  await pool.query('INSERT INTO user_labels (user_id, name) VALUES ($1, $2) ON CONFLICT DO NOTHING', [req.user.user_id, name]);
  res.status(201).json({ name });
}));

// ---------------------------------------------------------------- search & contacts

app.get('/search', auth, wrap(async (req, res) => {
  const q = parseSearch(String(req.query.q ?? ''));
  const { rows } = await pool.query(
    `SELECT m.message_pk, m.from_address, m.subject, m.snippet, m.has_attachments, mb.labels, mb.is_read, mb.thread_id, m.sent_at,
            ts_rank(m.search_vector, websearch_to_tsquery('english', $2)) AS rank
       FROM mailbox mb JOIN messages m USING (message_pk)
      WHERE mb.user_id = $1
        AND ($2 = '' OR m.search_vector @@ websearch_to_tsquery('english', $2) OR m.search_vector @@ websearch_to_tsquery('simple', $2))
        AND ($3::text IS NULL OR m.from_address ILIKE '%' || $3 || '%' OR m.from_name ILIKE '%' || $3 || '%')
        AND ($4::text IS NULL OR array_to_string(m.to_addresses || m.cc_addresses, ' ') ILIKE '%' || $4 || '%')
        AND ($5::text IS NULL OR m.subject ILIKE '%' || $5 || '%')
        AND (CASE WHEN $6::text IS NULL THEN NOT (mb.labels && ARRAY['SPAM', 'TRASH']) ELSE $6 = ANY(mb.labels) END)
        AND ($7::boolean IS NULL OR mb.is_read = NOT $7)
        AND ($8::boolean IS NULL OR mb.is_starred = $8)
        AND ($9::boolean IS NULL OR m.has_attachments = $9)
      ORDER BY rank DESC, m.sent_at DESC LIMIT 50`,
    [req.user.user_id, q.text, q.from, q.to, q.subject, q.label, q.isUnread, q.isStarred, q.hasAttachment]);
  res.json({ query: q, results: rows });
}));

app.get('/contacts', auth, wrap(async (req, res) => res.json(await mail.searchContacts(req.user.user_id, req.query.q))));

// ---------------------------------------------------------------- real-time

const listeners = new Map(); // userId -> Set<res>
await sub.psubscribe(key('user:*'));
sub.on('pmessage', (_p, channel, msg) => {
  const userId = channel.slice(key('user:').length);
  for (const res of listeners.get(userId) ?? []) res.write(`data: ${msg}\n\n`);
});
app.get('/events', auth, (req, res) => {
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
  res.write(': connected\n\n');
  const id = String(req.user.user_id);
  if (!listeners.has(id)) listeners.set(id, new Set());
  listeners.get(id).add(res);
  const ping = setInterval(() => res.write(': ping\n\n'), 25_000);
  req.on('close', () => {
    clearInterval(ping);
    listeners.get(id)?.delete(res);
  });
});

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ code: 'BAD_JSON', error: 'invalid JSON' });
  const status = err.status ?? 500;
  if (status >= 500) console.error('[api]', err);
  res.status(status >= 400 && status < 600 ? status : 500).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message });
});

app.listen(config.apiPort, () => console.log(`[api] ${config.domain} on :${config.apiPort}`));
