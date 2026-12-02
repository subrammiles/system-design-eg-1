import assert from 'node:assert/strict';
import { test } from 'node:test';
import { config } from '../src/shared/config.js';
import { canBatch, canTransition, cancelRefund, courierScore, etaBucket, evaluateCoupon, orderStops, priceOrder, restaurantEtaMin, rewardPoints, surgeMultiplier } from '../src/shared/rules.js';

const P = config.pricing;

test('state machine: happy path allowed, skipping steps and leaving terminal states not', () => {
  for (const [a, b] of [['CREATED', 'PAID'], ['PAID', 'ACCEPTED'], ['ACCEPTED', 'PREPARING'], ['PREPARING', 'READY'], ['READY', 'PICKED_UP'], ['PICKED_UP', 'DELIVERED']]) assert.ok(canTransition(a, b));
  assert.ok(!canTransition('PAID', 'PICKED_UP'));
  assert.ok(!canTransition('PICKED_UP', 'CANCELLING')); // food is on the way: no cancel
  assert.ok(!canTransition('DELIVERED', 'CANCELLING'));
});

test('pricing: items + delivery (2 km free, then per km) + surge + small-order fee + 5% tax', () => {
  // 1 x 100 rupees, 3.5 km, surge 1.5
  const p = priceOrder({ items: [{ price: 10000, qty: 1 }], distanceM: 3500, surge: 1.5, pricing: P });
  assert.equal(p.subtotal, 10000);
  assert.equal(p.delivery_fee, 2000 + 1200);       // 1.5 billable km x 800
  assert.equal(p.surge_fee, 1600);                 // 50% of 3200
  assert.equal(p.small_order_fee, 1500);           // below 149
  assert.equal(p.tax, 500);
  assert.equal(p.total, 10000 + 3200 + 1600 + 1500 + 500);
  const capped = priceOrder({ items: [{ price: 30000, qty: 1 }], distanceM: 1000, surge: 9, pricing: P });
  assert.equal(capped.surge_fee, 2000);             // surge capped at 2x
  const prem = priceOrder({ items: [{ price: 25000, qty: 1 }], distanceM: 1000, surge: 2, premium: true, pricing: P });
  assert.equal(prem.delivery_fee + prem.surge_fee, 0); // premium free delivery above 199
});

test('coupons: percent with cap, min order, new users, per-user and global limits, free delivery', () => {
  const pct = { kind: 'PERCENT', value: 50, max_discount: 10000, min_order: 0, per_user_limit: 1, used_count: 0, total_limit: null };
  assert.equal(evaluateCoupon(pct, { subtotal: 50000, usedByUser: 0 }).discount, 10000);
  assert.equal(evaluateCoupon(pct, { subtotal: 10000, usedByUser: 0 }).discount, 5000);
  assert.equal(evaluateCoupon(pct, { subtotal: 10000, usedByUser: 1 }).ok, false);
  assert.equal(evaluateCoupon({ ...pct, min_order: 50000 }, { subtotal: 49900, usedByUser: 0 }).ok, false);
  assert.equal(evaluateCoupon({ ...pct, new_users_only: true }, { subtotal: 100, isNewUser: false, usedByUser: 0 }).ok, false);
  assert.equal(evaluateCoupon({ ...pct, total_limit: 3, used_count: 3 }, { subtotal: 100, usedByUser: 0 }).reason, 'coupon fully redeemed');
  assert.equal(evaluateCoupon({ ...pct, valid_to: new Date(Date.now() - 1000) }, { subtotal: 100, usedByUser: 0 }).ok, false);
  const fd = evaluateCoupon({ ...pct, kind: 'FREE_DELIVERY' }, { subtotal: 100, usedByUser: 0 });
  const p = priceOrder({ items: [{ price: 20000, qty: 1 }], distanceM: 5000, surge: 1.4, coupon: fd, pricing: P });
  assert.equal(p.delivery_fee + p.surge_fee, 0);
  const flat = evaluateCoupon({ ...pct, kind: 'FLAT', value: 30000, max_discount: null }, { subtotal: 20000, usedByUser: 0 });
  assert.equal(flat.discount, 20000); // never more than the food
});

test('cancel refund: full before cooking or in the grace period, only fees afterwards', () => {
  const o = { total: 30000, delivery_fee: 3000, surge_fee: 500, small_order_fee: 0 };
  const old = new Date(Date.now() - 5 * 60_000);
  assert.equal(cancelRefund({ ...o, status: 'PAID', created_at: old }, { graceS: 60 }).refund, 30000);
  assert.equal(cancelRefund({ ...o, status: 'PREPARING', created_at: new Date() }, { graceS: 60 }).refund, 30000);
  assert.equal(cancelRefund({ ...o, status: 'PREPARING', created_at: old }, { graceS: 60 }).refund, 3500);
});

test('surge, ETA buckets, reward points', () => {
  assert.equal(surgeMultiplier(2, 4), 1);
  assert.equal(surgeMultiplier(9, 3), 1.5);
  assert.equal(surgeMultiplier(100, 0), 2);
  assert.equal(restaurantEtaMin(2000, 15), 15 + 5 + 8);
  assert.equal(etaBucket(18), '0-20 min');
  assert.equal(etaBucket(28), '20-30 min');
  assert.equal(etaBucket(50), '45+ min');
  assert.equal(rewardPoints(45990), 45);
});

test('courier score: closer, on-time, fresher couriers rank higher; vehicles fit the job', () => {
  const base = { etaS: 300, secondsUntilReady: 300, vehicle: 'BIKE', rating: 4.8, recentDeliveries: 1 };
  assert.ok(courierScore(base) > courierScore({ ...base, etaS: 900 }));
  // arriving 10 min before the food is ready wastes the courier: worse than arriving on time
  assert.ok(courierScore({ ...base, etaS: 120, secondsUntilReady: 720 }) < courierScore({ ...base, etaS: 600, secondsUntilReady: 720 }));
  assert.ok(courierScore(base) > courierScore({ ...base, recentDeliveries: 6 }));
  assert.ok(courierScore({ ...base, vehicle: 'CAR', orders: 2 }) > courierScore({ ...base, vehicle: 'BIKE', orders: 2 }));
});

test('batching and stop order', () => {
  const now = Date.now();
  const a = { restaurant_id: 'r1', ready_at: new Date(now), drop_lat: 12.97, drop_lon: 77.59 };
  const b = { restaurant_id: 'r1', ready_at: new Date(now + 120_000), drop_lat: 12.975, drop_lon: 77.595 };
  const cfg = config.dispatch;
  assert.ok(canBatch(a, b, cfg));
  assert.ok(!canBatch(a, { ...b, restaurant_id: 'r2' }, cfg));
  assert.ok(!canBatch(a, { ...b, ready_at: new Date(now + 20 * 60_000) }, cfg));
  assert.ok(!canBatch(a, { ...b, drop_lat: 13.05 }, cfg));
  const stops = orderStops({ lat: 12.96, lon: 77.59 }, [{ id: 'far', lat: 12.99, lon: 77.59 }, { id: 'near', lat: 12.965, lon: 77.59 }]);
  assert.deepEqual(stops.map((s) => s.id), ['near', 'far']);
});
