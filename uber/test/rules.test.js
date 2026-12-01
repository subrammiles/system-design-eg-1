import { test } from 'node:test';
import assert from 'node:assert/strict';
import { config } from '../src/shared/config.js';
import {
  canTransition, driverScore, fare, finalFare, openDigest, sealDigest, signQuote, smoothSurge, surgeMultiplier, verifyQuote,
} from '../src/shared/rules.js';
import { geohashNeighbors } from '../src/shared/geo.js';

const P = config.pricing;

test('trip state machine: only legal transitions', () => {
  assert.ok(canTransition('DISPATCHING', 'ACCEPTED'));
  assert.ok(canTransition('ACCEPTED', 'DISPATCHING'), 'driver cancels -> re-match');
  assert.ok(!canTransition('COMPLETED', 'IN_PROGRESS'));
  assert.ok(!canTransition('IN_PROGRESS', 'CANCELLED'), 'no cancelling a trip in progress');
  assert.ok(!canTransition('REQUESTED', 'COMPLETED'));
});

test('fare: base + distance + time, vehicle class, surge, minimum', () => {
  const f = fare({ distanceM: 8000, durationS: 1200, vehicleType: 'MINI', surge: 1, pricing: P });
  assert.equal(f.total, 5000 + 8 * 1200 + 20 * 200); // ₹186
  assert.equal(fare({ distanceM: 8000, durationS: 1200, vehicleType: 'SEDAN', surge: 1, pricing: P }).total, Math.round((18600 * 1.3) / 100) * 100);
  assert.equal(fare({ distanceM: 8000, durationS: 1200, surge: 1.5, pricing: P }).total, 27900);
  assert.equal(fare({ distanceM: 200, durationS: 60, pricing: P }).total, P.minimum);
});

test('upfront fare holds unless the trip is 25%+ longer', () => {
  const base = { quoted: 18600, estimatedDistanceM: 8000, actualDurationS: 1500, vehicleType: 'MINI', surge: 1, pricing: P };
  assert.deepEqual(finalFare({ ...base, actualDistanceM: 9500 }), { total: 18600, basis: 'upfront' });
  const longer = finalFare({ ...base, actualDistanceM: 12000 });
  assert.ok(longer.total > 18600);
  assert.match(longer.basis, /recalculated/);
});

test('surge: demand/supply ratio, capped; smoothing makes a gradient', () => {
  assert.equal(surgeMultiplier(5, 10), 1);
  assert.equal(surgeMultiplier(30, 10), 2);
  assert.equal(surgeMultiplier(500, 1), 3);
  const hot = 'tdr1v9';
  const s = smoothSurge(new Map([[hot, 3]]));
  const nb = geohashNeighbors(hot);
  assert.equal(s.get(hot), 2.0);                       // 0.5*3 + 8*0.0625*1
  assert.ok(nb.every((n) => s.get(n) > 1 && s.get(n) < s.get(hot)), 'neighbours get a smaller surge (no cliff)');
});

test('driver ranking: ETA dominates, fairness breaks near-ties', () => {
  const near = driverScore({ etaS: 120, rating: 4.6, acceptanceRate: 0.9, idleS: 60 });
  const far = driverScore({ etaS: 600, rating: 5, acceptanceRate: 1, idleS: 1800 });
  assert.ok(near > far);
  const busy = driverScore({ etaS: 180, rating: 4.8, acceptanceRate: 0.95, idleS: 30 });
  const waiting = driverScore({ etaS: 200, rating: 4.8, acceptanceRate: 0.95, idleS: 1500 });
  assert.ok(waiting > busy, 'a driver idle for 25 min wins a near-tie');
});

test('signed quote + encrypted state digest', () => {
  const q = signQuote({ fare: 18600, exp: Date.now() + 1000 }, 'k');
  assert.equal(verifyQuote(q, 'k').fare, 18600);
  assert.equal(verifyQuote(q.replace(/^./, 'x'), 'k'), null);
  const d = sealDigest({ ride_id: 'r1', status: 'IN_PROGRESS' }, 'secret');
  assert.equal(openDigest(d, 'secret').status, 'IN_PROGRESS');
  assert.equal(openDigest(d, 'other'), null, 'wrong key');
  const tampered = Buffer.from(d, 'base64url');
  tampered[tampered.length - 1] ^= 1;
  assert.equal(openDigest(tampered.toString('base64url'), 'secret'), null, 'tampering detected');
  assert.ok(!Buffer.from(d, 'base64url').toString().includes('IN_PROGRESS'), 'opaque to the phone');
});
