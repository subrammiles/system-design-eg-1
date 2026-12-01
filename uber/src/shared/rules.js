// Pure business rules (no I/O): trip state machine, fares, surge, driver ranking,
// signed quotes and the encrypted state digest.
import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { geohashNeighbors } from './geo.js';

// ------------------------------------------------------------------ trip state machine
//
//   REQUESTED -> DISPATCHING -> ACCEPTED -> ARRIVED -> IN_PROGRESS -> COMPLETED
//        \            \            \           \
//         +------------+------------+-----------+--> CANCELLED      (NO_DRIVERS if matching gives up)
//
// Ride assignment must be strongly consistent: every transition is a conditional UPDATE
// "... WHERE status = <expected>", so two concurrent actors can never both succeed.
export const TRANSITIONS = {
  REQUESTED: ['DISPATCHING', 'CANCELLED'],
  DISPATCHING: ['ACCEPTED', 'NO_DRIVERS', 'CANCELLED'],
  ACCEPTED: ['ARRIVED', 'DISPATCHING', 'CANCELLED'], // DISPATCHING again = driver cancelled -> re-match
  ARRIVED: ['IN_PROGRESS', 'CANCELLED'],
  IN_PROGRESS: ['COMPLETED'],
  COMPLETED: [],
  CANCELLED: [],
  NO_DRIVERS: [],
};
export const canTransition = (from, to) => TRANSITIONS[from]?.includes(to) ?? false;

// ------------------------------------------------------------------ fares (paise)

/** Fare = (base + perKm x km + perMin x min) x vehicle x surge, never below the minimum. */
export function fare({ distanceM, durationS, vehicleType = 'MINI', surge = 1, pricing }) {
  const km = distanceM / 1000;
  const min = durationS / 60;
  const raw = (pricing.base + pricing.perKm * km + pricing.perMin * min) * (pricing.vehicleMultiplier[vehicleType] ?? 1);
  const total = Math.max(pricing.minimum, Math.round((raw * surge) / 100) * 100); // round to ₹1
  return {
    total,
    breakdown: {
      base: pricing.base, distance: Math.round(pricing.perKm * km), time: Math.round(pricing.perMin * min),
      vehicle_multiplier: pricing.vehicleMultiplier[vehicleType] ?? 1, surge, minimum_applied: total === pricing.minimum,
    },
  };
}

/**
 * Upfront pricing: the rider pays the quoted fare, unless the actual trip was much longer
 * (detour / changed destination): then recompute from the real distance and time.
 */
export function finalFare({ quoted, estimatedDistanceM, actualDistanceM, actualDurationS, vehicleType, surge, pricing }) {
  if (actualDistanceM <= estimatedDistanceM * 1.25) return { total: quoted, basis: 'upfront' };
  const f = fare({ distanceM: actualDistanceM, durationS: actualDurationS, vehicleType, surge, pricing });
  return { total: Math.max(quoted, f.total), basis: 'recalculated (route 25%+ longer than estimated)' };
}

// ------------------------------------------------------------------ surge

/** Demand/supply -> multiplier: 1.0 while supply keeps up, rising 0.5x per unit of excess ratio, capped. */
export function surgeMultiplier(demand, supply, cap = 3) {
  const ratio = demand / Math.max(supply, 1);
  return Number(Math.min(cap, Math.max(1, 1 + (ratio - 1) * 0.5)).toFixed(2));
}

/**
 * Gradient ("Gaussian-blurred") surge: each cell's price is a weighted average of itself and its
 * 8 neighbours, so prices don't cliff at a cell edge and drivers don't cluster on the boundary.
 * @param {Map<string, number>} raw  cell -> raw multiplier (missing = 1.0)
 */
export function smoothSurge(raw) {
  const out = new Map();
  const cells = new Set(raw.keys());
  for (const c of raw.keys()) for (const n of geohashNeighbors(c)) cells.add(n);
  for (const c of cells) {
    const nb = geohashNeighbors(c);
    const v = 0.5 * (raw.get(c) ?? 1) + nb.reduce((s, n) => s + 0.0625 * (raw.get(n) ?? 1), 0);
    if (v > 1.005) out.set(c, Number(v.toFixed(2)));
  }
  return out;
}

// ------------------------------------------------------------------ driver ranking

/**
 * Higher is better. ETA dominates (rider wait time); rating and acceptance rate keep quality;
 * idle time spreads trips fairly (a driver waiting 20 min beats one who just finished a trip).
 */
export function driverScore({ etaS, rating = 5, acceptanceRate = 1, idleS = 0 }) {
  const eta = 1 - Math.min(etaS, 900) / 900;            // 0 min -> 1, 15+ min -> 0
  const quality = (Math.max(rating, 1) - 1) / 4;        // 1..5 stars -> 0..1
  const fairness = Math.min(idleS, 1800) / 1800;        // up to 30 min idle
  return Number((0.6 * eta + 0.15 * quality + 0.15 * acceptanceRate + 0.1 * fairness).toFixed(4));
}

// ------------------------------------------------------------------ signed upfront quotes

export function signQuote(payload, secret) {
  const data = Buffer.from(JSON.stringify(payload)).toString('base64url');
  return `${data}.${createHmac('sha256', secret).update(data).digest('base64url')}`;
}

export function verifyQuote(token, secret, now = Date.now()) {
  if (typeof token !== 'string') return null;
  const [data, sig] = token.split('.');
  const expected = Buffer.from(createHmac('sha256', secret).update(data ?? '').digest('base64url'));
  if (!sig || expected.length !== Buffer.from(sig).length || !timingSafeEqual(expected, Buffer.from(sig))) return null;
  const q = JSON.parse(Buffer.from(data, 'base64url').toString());
  return q.exp >= now ? q : null;
}

// ------------------------------------------------------------------ state digest (data-centre failover)

/**
 * The server hands the driver's phone an encrypted, authenticated snapshot of the trip after
 * every transition. If a data centre is lost, the backup rebuilds the trip from the phone's digest.
 * AES-256-GCM: the phone can't read or alter it.
 */
export function sealDigest(state, key) {
  const k = createHash('sha256').update(key).digest();
  const iv = randomBytes(12);
  const c = createCipheriv('aes-256-gcm', k, iv);
  const body = Buffer.concat([c.update(JSON.stringify({ ...state, sealed_at: Date.now() })), c.final()]);
  return Buffer.concat([iv, c.getAuthTag(), body]).toString('base64url');
}

export function openDigest(digest, key) {
  try {
    const buf = Buffer.from(digest, 'base64url');
    const k = createHash('sha256').update(key).digest();
    const d = createDecipheriv('aes-256-gcm', k, buf.subarray(0, 12));
    d.setAuthTag(buf.subarray(12, 28));
    return JSON.parse(Buffer.concat([d.update(buf.subarray(28)), d.final()]).toString());
  } catch {
    return null;
  }
}
