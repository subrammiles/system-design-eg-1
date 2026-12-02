// Mock payment gateway (stands in for Stripe/Razorpay). Behaviour depends on the test token:
//   tok_visa      success
//   tok_declined  402 declined (definitive failure)
//   tok_slow      charge SUCCEEDS but the response takes 6 s (callers time out -> outcome unknown)
//   tok_error     500 and no charge made (unknown to the caller, actually failed)
//   tok_refund_fail  charge succeeds; every refund of it fails with 503 (bank-side outage)
// Idempotency: the same idempotency_key always returns the same charge and never charges twice.
import express from 'express';
import { randomBytes } from 'node:crypto';

const app = express();
app.use(express.json());
const charges = new Map(); // idempotency_key -> charge
const refunds = new Map();
const stats = { charge_requests: 0, charges_created: 0, captured: 0, refunded: 0 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

app.post('/v1/charges', async (req, res) => {
  const { idempotency_key: key, amount, currency = 'INR', source } = req.body ?? {};
  stats.charge_requests++;
  if (!key || !Number.isInteger(amount) || amount <= 0) return res.status(400).json({ error: 'idempotency_key and positive integer amount required' });
  const existing = charges.get(key);
  if (existing) return res.status(existing.status === 'succeeded' ? 200 : 402).json({ ...existing, idempotent_replay: true });
  if (source === 'tok_error') return res.status(500).json({ error: 'gateway internal error' });
  const charge = { id: `ch_${randomBytes(6).toString('hex')}`, idempotency_key: key, amount, currency, source, created: Date.now() };
  if (source === 'tok_declined') {
    Object.assign(charge, { status: 'failed', decline_code: 'insufficient_funds' });
    charges.set(key, charge);
    return res.status(402).json(charge);
  }
  Object.assign(charge, { status: 'succeeded' });
  charges.set(key, charge);
  stats.charges_created++;
  stats.captured += amount;
  if (source === 'tok_slow') await sleep(6000); // money moved; the caller will have given up waiting
  res.json(charge);
});

app.get('/v1/charges', (req, res) => {
  const c = charges.get(String(req.query.idempotency_key));
  if (!c) return res.status(404).json({ error: 'no such charge' });
  res.json(c);
});

app.post('/v1/refunds', (req, res) => {
  const { idempotency_key: key, charge_id: chargeId, amount } = req.body ?? {};
  if (refunds.has(key)) return res.json({ ...refunds.get(key), idempotent_replay: true });
  const charge = [...charges.values()].find((c) => c.id === chargeId && c.status === 'succeeded');
  if (!charge) return res.status(404).json({ error: 'charge not found' });
  if (charge.source === 'tok_refund_fail') return res.status(503).json({ error: 'issuer unavailable' });
  const already = [...refunds.values()].filter((r) => r.charge_id === chargeId).reduce((a, r) => a + r.amount, 0);
  if (amount <= 0 || already + amount > charge.amount) return res.status(400).json({ error: 'refund exceeds charge' });
  const refund = { id: `re_${randomBytes(6).toString('hex')}`, charge_id: chargeId, amount, status: 'succeeded' };
  refunds.set(key, refund);
  stats.refunded += amount;
  res.json(refund);
});

app.get('/v1/stats', (_req, res) => res.json(stats));
app.get('/health', (_req, res) => res.json({ ok: true }));
app.listen(Number(process.env.PORT ?? 4001), () => console.log('[payment-gateway] listening'));
