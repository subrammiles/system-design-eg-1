// Payment service: a Kafka consumer of trip events (the trip never waits on the card network).
//
//   TRIP_COMPLETED / RIDE_CANCELLED (with fee) / PAYMENT_RETRY
//     -> payments row (idempotency key per ride + attempt) -> gateway charge
//        SUCCEEDED -> ride PAID, receipt pushed to the rider
//        FAILED    -> SAGA COMPENSATION: ride PAYMENT FAILED, rider's outstanding balance += fare
//                     (new ride requests blocked until settled; flagged for follow-up). The trip
//                     itself is NOT rolled back - it happened; the debt is recorded instead.
//        UNKNOWN   -> reconciled by asking the gateway with the same idempotency key
import { config } from '../shared/config.js';
import { createPg, createRedis, kafka, retry, sleep, tracer, withTx } from '../shared/clients.js';
import { pushToUser } from '../shared/push.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const trace = tracer(redis, 'payments');

async function gateway(path, body, method = 'POST') {
  try {
    const res = await fetch(`${config.paymentGatewayUrl}${path}`, {
      method, headers: { 'content-type': 'application/json' }, body: body && JSON.stringify(body), signal: AbortSignal.timeout(3000),
    });
    const json = await res.json().catch(() => ({}));
    if (res.status === 200 && json.status === 'succeeded') return { status: 'SUCCEEDED', ref: json.id };
    if (res.status === 402 || json.status === 'failed') return { status: 'FAILED', error: json.decline_code ?? 'declined' };
    if (res.status === 404 && method === 'GET') return { status: 'FAILED', error: 'charge never created' };
    return { status: 'UNKNOWN', error: `HTTP ${res.status}` };
  } catch (err) {
    return { status: 'UNKNOWN', error: err.message };
  }
}

async function charge(rideId, reason, traceId) {
  const r = (await pool.query(
    `SELECT r.*, u.payment_token FROM rides r JOIN users u ON u.user_id = r.rider_id WHERE r.ride_id = $1`, [rideId])).rows[0];
  if (!r || !r.final_fare || r.payment_status === 'PAID') return;
  const attempt = (await pool.query(`SELECT count(*)::int AS n FROM payments WHERE ride_id = $1`, [rideId])).rows[0].n;
  const key = reason === 'retry' ? `ride:${rideId}:retry:${attempt}` : `ride:${rideId}`;
  const ins = await pool.query(
    `INSERT INTO payments (payment_id, ride_id, rider_id, idempotency_key, amount, status) VALUES ($1, $2, $3, $4, $5, 'PENDING')
     ON CONFLICT (idempotency_key) DO NOTHING RETURNING payment_id`, [`pay_${rideId}_${attempt}`, rideId, r.rider_id, key, r.final_fare]);
  if (!ins.rowCount && reason !== 'reconcile') return; // already processed this event (at-least-once delivery)
  const res = await gateway('/v1/charges', { idempotency_key: key, amount: r.final_fare, currency: 'INR', source: r.payment_token });
  await settle(r, key, res, traceId);
}

async function settle(r, key, res, traceId) {
  await withTx(pool, async (c) => {
    await c.query('UPDATE payments SET status = $2, gateway_ref = $3, error = $4 WHERE idempotency_key = $1', [key, res.status, res.ref ?? null, res.error ?? null]);
    if (res.status === 'SUCCEEDED') {
      const wasFailed = (await c.query(`SELECT payment_status FROM rides WHERE ride_id = $1`, [r.ride_id])).rows[0].payment_status === 'FAILED';
      await c.query(`UPDATE rides SET payment_status = 'PAID' WHERE ride_id = $1`, [r.ride_id]);
      if (wasFailed) await c.query('UPDATE users SET outstanding_balance = GREATEST(outstanding_balance - $2, 0) WHERE user_id = $1', [r.rider_id, r.final_fare]);
    } else if (res.status === 'FAILED') {
      const upd = await c.query(`UPDATE rides SET payment_status = 'FAILED' WHERE ride_id = $1 AND payment_status <> 'FAILED'`, [r.ride_id]);
      if (upd.rowCount) await c.query('UPDATE users SET outstanding_balance = outstanding_balance + $2 WHERE user_id = $1', [r.rider_id, r.final_fare]);
    }
  });
  if (res.status === 'SUCCEEDED') {
    await pushToUser(redis, r.rider_id, { type: 'receipt', ride_id: r.ride_id, amount: r.final_fare, text: `Paid ₹${r.final_fare / 100}` });
  } else if (res.status === 'FAILED') {
    await pushToUser(redis, r.rider_id, { type: 'payment_failed', ride_id: r.ride_id, amount: r.final_fare, text: 'Payment failed - update your payment method' });
  }
  console.log(`[payments] ${r.ride_id} ${res.status}${res.error ? ` (${res.error})` : ''} ₹${r.final_fare / 100}`);
  await trace(traceId ?? r.trace_id, `payment.${res.status.toLowerCase()}`, { ride_id: r.ride_id, amount: r.final_fare });
}

// Reconcile UNKNOWN outcomes by idempotency key (never charge blindly twice).
setInterval(async () => {
  const { rows } = await pool.query(`SELECT p.*, r.trace_id, r.final_fare, r.rider_id FROM payments p JOIN rides r USING (ride_id) WHERE p.status = 'UNKNOWN' LIMIT 20`);
  for (const p of rows) {
    const res = await gateway(`/v1/charges?idempotency_key=${encodeURIComponent(p.idempotency_key)}`, undefined, 'GET');
    if (res.status !== 'UNKNOWN') await settle({ ride_id: p.ride_id, rider_id: p.rider_id, final_fare: p.final_fare, trace_id: p.trace_id }, p.idempotency_key, res);
  }
}, 5000).unref();

const consumer = kafka.consumer({ groupId: 'payments' });
await retry('kafka', () => consumer.connect());
await consumer.subscribe({ topic: config.topics.trips });
await consumer.run({
  eachMessage: async ({ message }) => {
    const e = JSON.parse(message.value.toString());
    const traceId = message.headers?.trace_id?.toString();
    for (let attempt = 1; ; attempt++) {
      try {
        if (e.type === 'TRIP_COMPLETED') await charge(e.ride_id, 'trip', traceId);
        else if (e.type === 'RIDE_CANCELLED' && e.cancellation_fee > 0) await charge(e.ride_id, 'cancellation fee', traceId);
        else if (e.type === 'PAYMENT_RETRY') await charge(e.ride_id, 'retry', traceId);
        return;
      } catch (err) {
        console.error(`[payments] ${e.ride_id} attempt ${attempt}:`, err.message);
        if (attempt >= 5) return; // left PENDING/UNKNOWN for the reconciler
        await sleep(500 * attempt);
      }
    }
  },
});
console.log('[payments] consuming', config.topics.trips);
