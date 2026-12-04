// Fake third-party providers (think SendGrid / SES for email, Twilio for SMS, FCM / APNs for push).
//
//   POST /send/:provider   { to, subject, body }   header Idempotency-Key
//   GET  /messages?to=     what actually reached a recipient
//   POST /admin/providers/:provider { mode }       ok | fail | slow | slow-once
//   GET  /admin/providers
//
// Like real providers, each one deduplicates on the Idempotency-Key it receives: a retry of a
// message it already accepted returns the original result instead of sending it again.
// Different providers don't share keys, which is why failing over after a TIMEOUT can duplicate.
import { randomUUID } from 'node:crypto';
import express from 'express';

const LATENCY_MS = Number(process.env.MOCK_LATENCY_MS ?? 100);
const SLOW_MS = 1500;
const providers = Object.fromEntries(['email-a', 'email-b', 'sms-a', 'sms-b', 'push-a'].map((p) => [p, { mode: 'ok', accepted: 0, rejected: 0, duplicates: 0 }]));
const byKey = new Map(); // `${provider}:${idempotencyKey}` -> message
const byTo = new Map();  // recipient -> messages
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const app = express();
app.use(express.json());
app.get('/health', (_req, res) => res.json({ status: 'ok' }));

app.post('/send/:provider', async (req, res) => {
  const name = req.params.provider;
  const p = providers[name];
  if (!p) return res.status(404).json({ error: 'unknown provider' });
  if (p.mode === 'fail') { p.rejected++; return res.status(503).json({ error: `${name} unavailable` }); }
  await sleep(LATENCY_MS * (0.5 + Math.random()));
  const key = `${name}:${req.get('Idempotency-Key') ?? randomUUID()}`;
  if (byKey.has(key)) { p.duplicates++; return res.json({ id: byKey.get(key).id, duplicate: true }); }
  const msg = { id: randomUUID(), provider: name, to: req.body.to, subject: req.body.subject, body: req.body.body, at: new Date().toISOString() };
  byKey.set(key, msg);
  if (!byTo.has(msg.to)) byTo.set(msg.to, []);
  byTo.get(msg.to).push(msg);
  p.accepted++;
  // The message IS sent, but the response is late: the caller times out and can't tell.
  if (p.mode === 'slow-once') { p.mode = 'ok'; await sleep(SLOW_MS); }
  if (p.mode === 'slow') await sleep(SLOW_MS);
  res.json({ id: msg.id });
});

app.get('/messages', (req, res) => res.json(byTo.get(req.query.to) ?? []));
app.get('/admin/providers', (_req, res) => res.json(providers));
app.post('/admin/providers/:provider', (req, res) => {
  const p = providers[req.params.provider];
  if (!p || !['ok', 'fail', 'slow', 'slow-once'].includes(req.body?.mode)) return res.status(400).json({ error: 'unknown provider or mode' });
  p.mode = req.body.mode;
  res.json({ [req.params.provider]: p });
});

app.listen(Number(process.env.PORT ?? 3000), () => console.log('[providers] listening'));
