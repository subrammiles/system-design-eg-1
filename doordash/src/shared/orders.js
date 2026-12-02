// Order write-side helpers shared by the API, the saga worker and the jobs.
import { config } from './config.js';
import { outbox } from './clients.js';
import { canTransition } from './rules.js';

export class ApiError extends Error {
  constructor(status, code, message, extra = {}) {
    super(message);
    Object.assign(this, { status, code, extra });
  }
}

/**
 * Conditional state transition (optimistic: WHERE status = ANY(from)) + history row + outbox event.
 * Returns the updated row, or throws 409 if the order is not in an allowed state (someone else moved it).
 */
export async function transition(c, orderId, from, to, { actor, sets = {}, event, detail, traceId } = {}) {
  for (const f of from) if (!canTransition(f, to)) throw new Error(`bad transition ${f} -> ${to}`);
  const keys = Object.keys(sets);
  const row = (await c.query(
    `UPDATE orders SET status = $3, version = version + 1, updated_at = now()${keys.map((k, i) => `, ${k} = $${i + 4}`).join('')}
      WHERE order_id = $1 AND status = ANY($2) RETURNING *`, [orderId, from, to, ...Object.values(sets)])).rows[0];
  if (!row) {
    const cur = (await c.query('SELECT status FROM orders WHERE order_id = $1', [orderId])).rows[0];
    throw new ApiError(cur ? 409 : 404, cur ? 'BAD_STATE' : 'NOT_FOUND', cur ? `order is ${cur.status}` : 'order not found', { status: cur?.status });
  }
  await c.query('INSERT INTO order_history (order_id, status, actor, detail) VALUES ($1, $2, $3, $4)', [orderId, to, actor, detail ?? null]);
  if (event) await outbox(c, config.topics.orders, orderId, { type: event, order_id: orderId, status: to, consumer_id: row.consumer_id, restaurant_id: row.restaurant_id, courier_id: row.courier_id, ...detail }, traceId ?? row.trace_id);
  return row;
}

/** Bump the restaurant version and emit a CDC event for the read side (Elasticsearch + menu cache). */
export async function catalogChanged(c, restaurantId, reason, traceId) {
  const { version } = (await c.query('UPDATE restaurants SET version = version + 1, updated_at = now() WHERE restaurant_id = $1 RETURNING version', [restaurantId])).rows[0];
  await outbox(c, config.topics.catalog, restaurantId, { type: 'RESTAURANT_CHANGED', restaurant_id: restaurantId, version, reason }, traceId);
  return version;
}

/** Give back tracked stock (order cancelled before cooking / payment failed). */
export async function restoreStock(c, order) {
  let soldOutBack = false;
  for (const it of order.items) {
    const r = (await c.query('UPDATE menu_items SET stock = stock + $2 WHERE item_id = $1 AND stock IS NOT NULL RETURNING stock', [it.item_id, it.qty])).rows[0];
    if (r && r.stock === it.qty) soldOutBack = true; // was 0: item is orderable again
  }
  if (soldOutBack) await catalogChanged(c, order.restaurant_id, 'back in stock');
}

/** Coupon reservation is released (cancel / reject / payment failure). */
export async function releaseCoupon(c, orderId) {
  const r = await c.query(`UPDATE coupon_redemptions SET status = 'RELEASED' WHERE order_id = $1 AND status = 'RESERVED' RETURNING code`, [orderId]);
  if (r.rowCount) await c.query('UPDATE coupons SET used_count = used_count - 1 WHERE code = $1', [r.rows[0].code]);
}
