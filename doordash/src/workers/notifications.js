// Notification service: order events -> the right people, on the right channel.
//   connected (WebSocket handler holds a socket)  -> realtime push through gw:{gateway}
//   not connected                                 -> mobile push (APNs/FCM stand-in: logged)
// Every notification is also stored (GET /me/notifications) so an app that reconnects can catch up.
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, retry } from '../shared/clients.js';
import { pushToUser } from '../shared/push.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const rupees = (p) => `₹${(p / 100).toFixed(0)}`;
const stats = { ws: 0, push: 0 };

async function notify(userId, kind, title, message) {
  const live = await pushToUser(redis, userId, { ...message, title });
  await pool.query('INSERT INTO notifications (user_id, kind, title, body, channel) VALUES ($1, $2, $3, $4, $5)',
    [userId, kind, title, message.text ?? null, live ? 'WS' : 'PUSH']);
  stats[live ? 'ws' : 'push']++;
}

await consume('notifications', [config.topics.orders], async (e) => {
  const o = (await pool.query(
    `SELECT o.*, r.name AS restaurant, r.owner_id, c.name AS courier FROM orders o JOIN restaurants r USING (restaurant_id)
       LEFT JOIN users c ON c.user_id = o.courier_id WHERE o.order_id = $1`, [e.order_id])).rows[0];
  if (!o) return;
  const toConsumer = (title, text, extra = {}) => notify(o.consumer_id, e.type, title, { type: 'order_update', order_id: o.order_id, event: e.type, status: o.status, text, ...extra });
  switch (e.type) {
    case 'ORDER_PAID':
      await toConsumer('Order placed', `Waiting for ${o.restaurant} to confirm`);
      await notify(o.owner_id, e.type, 'New order', { type: 'new_order', order_id: o.order_id, items: o.items, total: o.total, text: `${o.items.length} item(s), ${rupees(o.total)}` });
      break;
    case 'ORDER_PAYMENT_FAILED': await toConsumer('Payment failed', 'Your payment did not go through - nothing was charged'); break;
    case 'ORDER_ACCEPTED': await toConsumer('Order confirmed', `${o.restaurant} is on it - ready in ~${Math.ceil(Number(o.prep_minutes))} min`, { ready_at: o.ready_at }); break;
    case 'ORDER_PREPARING': await toConsumer('Being prepared', `${o.restaurant} started cooking`); break;
    case 'ORDER_READY':
      await toConsumer('Food is ready', 'Waiting for the courier to pick it up');
      if (o.courier_id) await notify(o.courier_id, e.type, 'Order ready', { type: 'order_ready', order_id: o.order_id, delivery_id: o.delivery_id, text: `Ready at ${o.restaurant}` });
      break;
    case 'COURIER_ASSIGNED': await toConsumer('Courier assigned', `${o.courier} will pick up your order`, { courier_id: e.courier_id, eta_s: e.eta_s }); break;
    case 'ORDER_PICKED_UP': await toConsumer('On the way', `${o.courier} picked up your food`); break;
    case 'ORDER_DELIVERED': await toConsumer('Delivered', 'Enjoy your meal! Rate your order'); break;
    case 'ORDER_REJECTED': await toConsumer('Order not accepted', `${o.restaurant} could not take your order (${e.reason ?? 'unavailable'}) - full refund on the way`); break;
    case 'ORDER_REFUNDED':
      await toConsumer(e.refund_status === 'FAILED' ? 'Refund delayed' : 'Refunded',
        e.refund_status === 'FAILED' ? 'Your refund is delayed - our support team has been notified' : `${rupees(e.refund)} refunded`, { refund: e.refund });
      break;
    case 'ORDER_CANCELLED':
      await toConsumer('Order cancelled', e.refund_status === 'FAILED' ? 'Refund delayed - our support team has been notified'
        : e.refund ? `${rupees(e.refund)} refunded (${e.policy})` : 'Nothing was charged', { refund: e.refund, refund_status: e.refund_status });
      if (e.stop_cooking) await notify(o.owner_id, e.type, 'STOP: order cancelled', { type: 'stop_cooking', order_id: o.order_id, text: 'The customer cancelled - stop preparing this order' });
      else if (['PAID'].includes(e.before)) await notify(o.owner_id, e.type, 'Order cancelled', { type: 'order_cancelled', order_id: o.order_id, text: 'Cancelled before you accepted' });
      break;
    default: break;
  }
});
setInterval(() => console.log('[notifications]', JSON.stringify(stats)), 30_000).unref();
console.log('[notifications] consuming', config.topics.orders);
