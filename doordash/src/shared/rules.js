// Pure business rules (no I/O): unit-tested in test/rules.test.js.
import { haversine } from './geo.js';

// ------------------------------------------------------------------ order state machine
//   CREATED -> PAID -> ACCEPTED -> PREPARING -> READY -> PICKED_UP -> DELIVERED
//   CREATED -> PAYMENT_FAILED            (saga: release stock + coupon)
//   PAID    -> REJECTED                  (restaurant said no / timed out; saga: refund, release, roll back points)
//   any pre-pickup state -> CANCELLING -> CANCELLED   (consumer cancel saga)
export const TRANSITIONS = {
  CREATED: ['PAID', 'PAYMENT_FAILED', 'CANCELLING'],
  PAID: ['ACCEPTED', 'REJECTED', 'CANCELLING'],
  ACCEPTED: ['PREPARING', 'READY', 'CANCELLING'],
  PREPARING: ['READY', 'CANCELLING'],
  READY: ['PICKED_UP', 'CANCELLING'],
  PICKED_UP: ['DELIVERED'],
  CANCELLING: ['CANCELLED'],
  DELIVERED: [], CANCELLED: [], REJECTED: [], PAYMENT_FAILED: [],
};
export const canTransition = (from, to) => TRANSITIONS[from]?.includes(to) ?? false;
export const ACTIVE = ['CREATED', 'PAID', 'ACCEPTED', 'PREPARING', 'READY', 'PICKED_UP', 'CANCELLING'];

// ------------------------------------------------------------------ coupons
/**
 * @param coupon  row from coupons
 * @param ctx     {subtotal, restaurantId, isNewUser, usedByUser, now}
 * @returns {{ok:boolean, reason?:string, discount:number, freeDelivery:boolean}}
 */
export function evaluateCoupon(coupon, { subtotal, restaurantId, isNewUser, usedByUser, now = Date.now() }) {
  const no = (reason) => ({ ok: false, reason, discount: 0, freeDelivery: false });
  if (!coupon) return no('unknown coupon');
  if (coupon.valid_from && now < new Date(coupon.valid_from).getTime()) return no('coupon not active yet');
  if (coupon.valid_to && now > new Date(coupon.valid_to).getTime()) return no('coupon expired');
  if (coupon.restaurant_id && coupon.restaurant_id !== restaurantId) return no('coupon not valid for this restaurant');
  if (coupon.new_users_only && !isNewUser) return no('coupon only for new users');
  if (subtotal < (coupon.min_order ?? 0)) return no(`minimum order ₹${coupon.min_order / 100}`);
  if (usedByUser >= coupon.per_user_limit) return no('coupon already used');
  if (coupon.total_limit != null && coupon.used_count >= coupon.total_limit) return no('coupon fully redeemed');
  if (coupon.kind === 'FREE_DELIVERY') return { ok: true, discount: 0, freeDelivery: true };
  let d = coupon.kind === 'PERCENT' ? Math.floor((subtotal * coupon.value) / 100) : coupon.value;
  if (coupon.max_discount) d = Math.min(d, coupon.max_discount);
  return { ok: true, discount: Math.min(d, subtotal), freeDelivery: false };
}

// ------------------------------------------------------------------ pricing
/**
 * Total = items - discount + delivery fee + surge + small-order fee + tax  (all integer paise)
 * @param o {items:[{price, qty}], distanceM, surge, premium, coupon?: evaluateCoupon() result, pricing}
 */
export function priceOrder({ items, distanceM, surge = 1, premium = false, coupon, pricing: p }) {
  const subtotal = items.reduce((s, i) => s + i.price * i.qty, 0);
  const discount = coupon?.ok ? coupon.discount : 0;
  const billableKm = Math.max(0, distanceM / 1000 - p.freeKm);
  let delivery = p.deliveryBase + Math.round(billableKm * p.deliveryPerKm);
  let surgeFee = Math.round(delivery * (Math.min(surge, p.surgeCap) - 1));
  const freeDelivery = coupon?.freeDelivery || (premium && subtotal >= p.premiumFreeDeliveryAbove);
  if (freeDelivery) { delivery = 0; surgeFee = 0; }
  const smallOrder = subtotal < p.smallOrderBelow ? p.smallOrderFee : 0;
  const tax = Math.round((subtotal - discount) * p.taxRate);
  const total = subtotal - discount + delivery + surgeFee + smallOrder + tax;
  return { subtotal, discount, delivery_fee: delivery, surge_fee: surgeFee, small_order_fee: smallOrder, tax, total, free_delivery: Boolean(freeDelivery) };
}

/** Cancellation refund: full before the restaurant starts (or within the grace period); afterwards the food is not refunded. */
export function cancelRefund(order, { now = Date.now(), graceS }) {
  const placedAgo = (now - new Date(order.created_at).getTime()) / 1000;
  if (['CREATED', 'PAID'].includes(order.status_before_cancel ?? order.status) || placedAgo <= graceS) {
    return { refund: order.total, policy: 'full refund' };
  }
  const nonFood = order.delivery_fee + order.surge_fee + order.small_order_fee;
  return { refund: nonFood, policy: 'restaurant already cooking: delivery fees refunded, food not' };
}

export const rewardPoints = (total) => Math.floor(total / 1000); // 1 point per ₹10

// ------------------------------------------------------------------ surge & ETA
/** Delivery-fee multiplier from open orders vs available couriers in a market cell. */
export function surgeMultiplier(demand, supply, cap = 2) {
  const ratio = demand / Math.max(supply, 1);
  return Number(Math.min(cap, Math.max(1, 1 + (ratio - 1) * 0.25)).toFixed(2));
}

/** Restaurant ETA for discovery: prep + handoff + ride at ~20 km/h city speed on a 1.3x detour factor. */
export function restaurantEtaMin(distanceM, avgPrepMin) {
  return Math.round(avgPrepMin + 5 + ((distanceM * 1.3) / 1000 / 20) * 60);
}
export function etaBucket(min) {
  if (min <= 20) return '0-20 min';
  if (min <= 30) return '20-30 min';
  if (min <= 45) return '30-45 min';
  return '45+ min';
}

// ------------------------------------------------------------------ dispatch
const VEHICLE_FIT = { small: { BIKE: 1, SCOOTER: 1, CAR: 0.8 }, big: { BIKE: 0.5, SCOOTER: 0.9, CAR: 1 } };
/**
 * Higher is better. The notes' Score = w1*distance + w2*vehicle + w3*rating - w4*timeUntilFoodReady,
 * made concrete:
 *   proximity  ETA to the restaurant (road network)
 *   jitFit     arrive when the food is ready: idle couriers at the counter and cold food both cost
 *   vehicle    bikes for short single drops; cars/scooters for batches and long drops
 *   rating     courier rating
 *   fairness   fewer deliveries in the last hour -> higher (spreads earnings)
 */
export function courierScore({ etaS, secondsUntilReady, vehicle, rating, recentDeliveries, orders = 1, dropDistanceM = 0 }) {
  const proximity = 1 / (1 + etaS / 300);
  const jitFit = 1 - Math.min(1, Math.abs(etaS - Math.max(0, secondsUntilReady)) / 600);
  const vfit = VEHICLE_FIT[orders > 1 || dropDistanceM > 4000 ? 'big' : 'small'][vehicle] ?? 0.8;
  const r = Math.min(1, Math.max(0, (rating - 3) / 2));
  const fairness = 1 / (1 + recentDeliveries);
  return Number((0.35 * proximity + 0.25 * jitFit + 0.1 * vfit + 0.15 * r + 0.15 * fairness).toFixed(4));
}

/** Two orders can share a courier: same restaurant, ready close together, drops close together. */
export function canBatch(a, b, { batchReadyWindowS, batchDropRadiusM }) {
  return a.restaurant_id === b.restaurant_id
    && Math.abs(new Date(a.ready_at) - new Date(b.ready_at)) / 1000 <= batchReadyWindowS
    && haversine(a.drop_lat, a.drop_lon, b.drop_lat, b.drop_lon) <= batchDropRadiusM;
}

/** Visit order for drops: nearest first from the restaurant (2-3 stops: exact enough). */
export function orderStops(from, drops) {
  const left = [...drops];
  const out = [];
  let cur = from;
  while (left.length) {
    left.sort((x, y) => haversine(cur.lat, cur.lon, x.lat, x.lon) - haversine(cur.lat, cur.lon, y.lat, y.lon));
    cur = left.shift();
    out.push(cur);
  }
  return out;
}
