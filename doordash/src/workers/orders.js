// Order saga orchestrator + payment service (consumer of order-events).
//
//   ORDER_CREATED   -> charge (idempotency key order:{id}:charge)
//                      SUCCEEDED -> PAID, reward points earned           -> ORDER_PAID (restaurant tablet rings)
//                      FAILED    -> PAYMENT_FAILED, stock + coupon released
//                      UNKNOWN   -> reconciled later by looking the key up at the gateway
//   ORDER_REJECTED  -> compensate: full refund, stock back, coupon back, points rolled back
//   ORDER_CANCEL_REQUESTED  (the notes' cancel saga)
//                   -> 1 refund (full in the grace period / before cooking, else fees only)
//                   -> 2 restaurant told to stop cooking (notification on ORDER_CANCELLED)
//                   -> 3 stock + coupon released, reward points rolled back
//                   -> 4 pulled out of dispatch (queue / delivery; the courier is freed)
//                   -> CANCELLED. A refund that keeps failing is the saga's COMPENSATING ACTION
//                      territory: retried, then a support ticket + "refund delayed" to the consumer.
//   ORDER_DELIVERED -> coupon redemption becomes USED
// Every step is idempotent (conditional updates, unique keys) because Kafka delivers at least once.
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, outbox, retry, sleep, tracer, withTx } from '../shared/clients.js';
import { pushToUser } from '../shared/push.js';
import { releaseCoupon, restoreStock, transition } from '../shared/orders.js';
import { cancelRefund, rewardPoints } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const trace = tracer(redis, 'order-saga');
const getOrder = async (c, oid) => (await c.query('SELECT o.*, u.payment_token FROM orders o JOIN users u ON u.user_id = o.consumer_id WHERE o.order_id = $1', [oid])).rows[0];

async function gateway(path, body, method = 'POST') {
  try {
    const res = await fetch(`${config.paymentGatewayUrl}${path}`, {
      method, headers: { 'content-type': 'application/json' }, body: body && JSON.stringify(body), signal: AbortSignal.timeout(3000),
    });
    const json = await res.json().catch(() => ({}));
    if (res.ok && json.status === 'succeeded') return { status: 'SUCCEEDED', ref: json.id };
    if (res.status === 402 || json.status === 'failed') return { status: 'FAILED', error: json.decline_code ?? 'declined' };
    if (res.status === 404 && method === 'GET') return { status: 'FAILED', error: 'charge never created' };
    return { status: 'UNKNOWN', error: `HTTP ${res.status}` };
  } catch (err) {
    return { status: 'UNKNOWN', error: err.message };
  }
}

// ---------------------------------------------------------------- charge
async function charge(oid, traceId) {
  const o = await getOrder(pool, oid);
  if (!o || o.status !== 'CREATED') return;
  const key = `order:${oid}:charge`;
  await pool.query(`INSERT INTO payments (payment_id, order_id, kind, idempotency_key, amount, status) VALUES ($1, $2, 'CHARGE', $3, $4, 'PENDING') ON CONFLICT DO NOTHING`,
    [`pay_${oid}`, oid, key, o.total]);
  const prev = (await pool.query('SELECT status FROM payments WHERE idempotency_key = $1', [key])).rows[0];
  if (prev.status === 'UNKNOWN') return; // the reconciler owns it now
  const res = prev.status === 'PENDING'
    ? await gateway('/v1/charges', { idempotency_key: key, amount: o.total, currency: 'INR', source: o.payment_token })
    : { status: prev.status };
  await settleCharge(oid, key, res, traceId ?? o.trace_id);
}

async function settleCharge(oid, key, res, traceId) {
  await pool.query('UPDATE payments SET status = $2, gateway_ref = COALESCE($3, gateway_ref), error = $4 WHERE idempotency_key = $1', [key, res.status, res.ref ?? null, res.error ?? null]);
  await trace(traceId, `payment.${res.status.toLowerCase()}`, { order_id: oid });
  if (res.status === 'UNKNOWN') return;
  const o = await getOrder(pool, oid);
  if (res.status === 'SUCCEEDED') {
    if (o.status !== 'CREATED') {
      // Consumer cancelled while the charge was in flight: the cancel saga saw no charge yet -> refund here.
      if (['CANCELLING', 'CANCELLED'].includes(o.status)) await refund(o, o.total, 'charged after cancellation');
      return;
    }
    const pts = rewardPoints(o.total);
    await withTx(pool, async (c) => {
      await transition(c, oid, ['CREATED'], 'PAID', { actor: 'payments', sets: { payment_status: 'PAID', charge_ref: res.ref ?? null, reward_points: pts },
        event: 'ORDER_PAID', detail: { total: o.total, reward_points: pts } });
      const ins = await c.query(`INSERT INTO reward_ledger (user_id, order_id, points, reason) VALUES ($1, $2, $3, 'earned') ON CONFLICT DO NOTHING`, [o.consumer_id, oid, pts]);
      if (ins.rowCount) await c.query('UPDATE users SET reward_points = reward_points + $2 WHERE user_id = $1', [o.consumer_id, pts]);
    }).catch((err) => { if (err.status !== 409) throw err; });
  } else {
    await withTx(pool, async (c) => {
      const row = await transition(c, oid, ['CREATED'], 'PAYMENT_FAILED', { actor: 'payments', sets: { payment_status: 'FAILED' },
        event: 'ORDER_PAYMENT_FAILED', detail: { reason: res.error } });
      await restoreStock(c, row);
      await releaseCoupon(c, oid);
    }).catch((err) => { if (err.status !== 409) throw err; });
  }
}

// ---------------------------------------------------------------- refund (+ compensating action on failure)
async function refund(o, amount, reason) {
  const ch = (await pool.query(`SELECT gateway_ref FROM payments WHERE order_id = $1 AND kind = 'CHARGE' AND status = 'SUCCEEDED'`, [o.order_id])).rows[0];
  if (!ch || amount <= 0) return { status: 'NOTHING_TO_REFUND', amount: 0 };
  const key = `order:${o.order_id}:refund`;
  const done = (await pool.query(`SELECT status, amount FROM payments WHERE idempotency_key = $1`, [key])).rows[0];
  if (done?.status === 'SUCCEEDED') return { status: 'REFUNDED', amount: done.amount };
  let last;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      const res = await fetch(`${config.paymentGatewayUrl}/v1/refunds`, {
        method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(3000),
        body: JSON.stringify({ idempotency_key: key, charge_id: ch.gateway_ref, amount }),
      });
      const json = await res.json().catch(() => ({}));
      if (res.ok && json.status === 'succeeded') {
        await pool.query(`INSERT INTO payments (payment_id, order_id, kind, idempotency_key, amount, status, gateway_ref) VALUES ($1, $2, 'REFUND', $3, $4, 'SUCCEEDED', $5)
                          ON CONFLICT (idempotency_key) DO UPDATE SET status = 'SUCCEEDED', gateway_ref = EXCLUDED.gateway_ref`, [`ref_${o.order_id}`, o.order_id, key, amount, json.id]);
        console.log(`[saga] ${o.order_id} refunded ₹${amount / 100} (${reason})`);
        return { status: 'REFUNDED', amount };
      }
      last = `HTTP ${res.status} ${json.error ?? ''}`;
    } catch (err) { last = err.message; }
    await sleep(400 * attempt);
  }
  // Compensation failed: record it, alert support, tell the consumer. Money is never silently lost.
  await pool.query(`INSERT INTO payments (payment_id, order_id, kind, idempotency_key, amount, status, error) VALUES ($1, $2, 'REFUND', $3, $4, 'FAILED', $5)
                    ON CONFLICT (idempotency_key) DO UPDATE SET status = 'FAILED', error = EXCLUDED.error`, [`ref_${o.order_id}`, o.order_id, key, amount, last]);
  await pool.query(`INSERT INTO support_tickets (order_id, kind, detail) VALUES ($1, 'REFUND_FAILED', $2) ON CONFLICT DO NOTHING`,
    [o.order_id, { amount, reason, error: last, attempts: 3 }]);
  console.log(`[saga] ${o.order_id} refund FAILED after 3 attempts -> support ticket`);
  return { status: 'FAILED', amount };
}

/** Undo the order's side effects (shared by cancel and reject). Runs inside the caller's transaction. */
async function releaseEverything(c, o, { restock }) {
  if (restock) await restoreStock(c, o);
  await releaseCoupon(c, o.order_id);
  const earned = (await c.query(`SELECT points FROM reward_ledger WHERE order_id = $1 AND reason = 'earned'`, [o.order_id])).rows[0];
  if (earned) {
    const ins = await c.query(`INSERT INTO reward_ledger (user_id, order_id, points, reason) VALUES ($1, $2, $3, 'rolled back') ON CONFLICT DO NOTHING`, [o.consumer_id, o.order_id, -earned.points]);
    if (ins.rowCount) await c.query('UPDATE users SET reward_points = reward_points - $2 WHERE user_id = $1', [o.consumer_id, earned.points]);
  }
  await c.query('DELETE FROM dispatch_queue WHERE order_id = $1', [o.order_id]);
  if (!o.delivery_id) return null;
  // Pull the order out of its delivery; an empty delivery is cancelled and its courier freed.
  const d = (await c.query(`UPDATE deliveries SET order_ids = array_remove(order_ids, $2), updated_at = now() WHERE delivery_id = $1 RETURNING *`, [o.delivery_id, o.order_id])).rows[0];
  if (d.order_ids.length === 0 && ['MATCHING', 'ASSIGNED'].includes(d.status)) {
    await c.query(`UPDATE deliveries SET status = 'CANCELLED' WHERE delivery_id = $1`, [d.delivery_id]);
    if (d.courier_id) await c.query(`UPDATE couriers SET status = 'AVAILABLE' WHERE courier_id = $1 AND status = 'BUSY'`, [d.courier_id]);
    await c.query(`UPDATE delivery_offers SET status = 'WITHDRAWN' WHERE delivery_id = $1 AND status = 'OFFERED'`, [d.delivery_id]);
  }
  return d;
}
async function afterRelease(d, o) {
  if (!d) return;
  if (d.courier_id) {
    if (d.order_ids.length === 0) await redis.hset(`courier:${d.courier_id}`, { status: 'AVAILABLE', delivery_id: '', orders: '', phase: '' });
    else await redis.hset(`courier:${d.courier_id}`, 'orders', d.order_ids.join(','));
    await pushToUser(redis, d.courier_id, { type: 'delivery_changed', delivery_id: d.delivery_id, removed_order: o.order_id, remaining: d.order_ids,
      text: d.order_ids.length ? 'One order in your batch was cancelled' : 'Delivery cancelled - you are available again' });
  }
}

async function cancelSaga(oid) {
  const o = await getOrder(pool, oid);
  if (!o || o.status !== 'CANCELLING') return;
  const { refund: amount, policy } = cancelRefund(o, { graceS: config.orders.cancelGraceS });
  const r = await refund(o, amount, 'consumer cancelled');
  const cooked = ['ACCEPTED', 'PREPARING', 'READY'].includes(o.status_before_cancel);
  let d = null;
  await withTx(pool, async (c) => {
    d = await releaseEverything(c, o, { restock: !cooked });
    await transition(c, oid, ['CANCELLING'], 'CANCELLED', {
      actor: 'saga', sets: { refund_amount: r.amount, refund_status: r.status === 'FAILED' ? 'FAILED' : r.amount ? 'REFUNDED' : null, payment_status: r.amount && r.status === 'REFUNDED' ? (r.amount === o.total ? 'REFUNDED' : 'PARTIALLY_REFUNDED') : o.payment_status },
      event: 'ORDER_CANCELLED', detail: { refund: r.amount, refund_status: r.status, policy, before: o.status_before_cancel, stop_cooking: cooked } });
  });
  await afterRelease(d, o);
}

async function rejectSaga(oid) {
  const o = await getOrder(pool, oid);
  if (!o || o.status !== 'REJECTED' || o.refund_status) return;
  const r = await refund(o, o.total, 'restaurant rejected');
  let d = null;
  await withTx(pool, async (c) => {
    d = await releaseEverything(c, o, { restock: true });
    await c.query(`UPDATE orders SET refund_amount = $2, refund_status = $3, payment_status = CASE WHEN $3 = 'REFUNDED' THEN 'REFUNDED' ELSE payment_status END WHERE order_id = $1`,
      [oid, r.amount, r.status === 'FAILED' ? 'FAILED' : 'REFUNDED']);
    await outbox(c, config.topics.orders, oid, { type: 'ORDER_REFUNDED', order_id: oid, consumer_id: o.consumer_id, refund: r.amount, refund_status: r.status }, o.trace_id);
  });
  await afterRelease(d, o);
}

// Reconcile charges whose outcome is unknown (gateway timeout): ask by idempotency key, never charge blindly again.
setInterval(async () => {
  try {
    const { rows } = await pool.query(`SELECT p.*, o.trace_id FROM payments p JOIN orders o USING (order_id) WHERE p.kind = 'CHARGE' AND p.status = 'UNKNOWN' LIMIT 20`);
    for (const p of rows) {
      const res = await gateway(`/v1/charges?idempotency_key=${encodeURIComponent(p.idempotency_key)}`, undefined, 'GET');
      if (res.status !== 'UNKNOWN') {
        console.log(`[saga] reconciled ${p.order_id}: ${res.status}`);
        await settleCharge(p.order_id, p.idempotency_key, res, p.trace_id);
      }
    }
  } catch (err) { console.error('[saga] reconcile', err.message); }
}, 3000).unref();

await consume('order-saga', [config.topics.orders], async (e, { traceId }) => {
  if (e.type === 'ORDER_CREATED') await charge(e.order_id, traceId);
  else if (e.type === 'ORDER_CANCEL_REQUESTED') await cancelSaga(e.order_id);
  else if (e.type === 'ORDER_REJECTED') await rejectSaga(e.order_id);
  else if (e.type === 'ORDER_DELIVERED') await pool.query(`UPDATE coupon_redemptions SET status = 'USED' WHERE order_id = $1 AND status = 'RESERVED'`, [e.order_id]);
});
console.log('[order-saga] consuming', config.topics.orders);
