import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FixedWindow, SlidingLog, SlidingWindowCounter, TokenBucket, localLimiterFor } from '../src/shared/algorithms.js';

const run = (limiter, times, key = 'k') => times.map((t) => limiter.check(key, t).allowed);

test('fixed window: limit per window, but a burst across the boundary gets 2x through', () => {
  const fw = new FixedWindow({ limit: 5, windowMs: 1000 });
  // 5 at t=990..994 (end of window 0) + 5 at t=1000..1004 (start of window 1): 10 allowed in 15 ms
  const times = [990, 991, 992, 993, 994, 1000, 1001, 1002, 1003, 1004];
  assert.equal(run(fw, times).filter(Boolean).length, 10);
  assert.equal(fw.check('k', 1005).allowed, false, 'window 1 is now full');
});

test('sliding log: never more than the limit in ANY window (property test vs brute force)', () => {
  let seed = 7;
  const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const sl = new SlidingLog({ limit: 5, windowMs: 1000 });
  const accepted = [];
  let t = 0;
  for (let i = 0; i < 2000; i++) {
    t += Math.floor(rnd() * 120);
    if (sl.check('k', t).allowed) accepted.push(t);
  }
  for (const a of accepted) {
    const inWindow = accepted.filter((b) => b > a - 1000 && b <= a).length;
    assert.ok(inWindow <= 5, `${inWindow} accepted in the window ending at ${a}`);
  }
  // The boundary burst that fools the fixed window is stopped here.
  const sl2 = new SlidingLog({ limit: 5, windowMs: 1000 });
  assert.equal(run(sl2, [990, 991, 992, 993, 994, 1000, 1001, 1002, 1003, 1004]).filter(Boolean).length, 5);
});

test('sliding log: retryAfter is exactly when the oldest request leaves the window', () => {
  const sl = new SlidingLog({ limit: 2, windowMs: 1000 });
  sl.check('k', 100); sl.check('k', 400);
  const r = sl.check('k', 500);
  assert.equal(r.allowed, false);
  assert.equal(r.retryAfterMs, 600); // 100 + 1000 - 500
  assert.equal(sl.check('k', 1101).allowed, true);
});

test('sliding window counter: weights the previous window; bounded overshoot vs exact', () => {
  const sc = new SlidingWindowCounter({ limit: 10, windowMs: 1000 });
  for (let i = 0; i < 10; i++) sc.check('k', 500 + i); // previous window full (10)
  // At t=1250 the previous window still counts 75%: 7.5 -> 2 more allowed (7.5 + 2 = 9.5, +1 > 10)
  assert.deepEqual(run(sc, [1250, 1251, 1252]), [true, true, false]);
  // At t=1900 only 10% of it counts: room again
  assert.equal(sc.check('k', 1900).allowed, true);
});

test('token bucket: allows a burst up to capacity, then exactly the refill rate', () => {
  const tb = new TokenBucket({ capacity: 5, refillPerSec: 2 });
  assert.equal(run(tb, [0, 0, 0, 0, 0, 0]).filter(Boolean).length, 5, 'burst of 5, 6th rejected');
  const r = tb.check('k', 100);
  assert.equal(r.allowed, false);
  assert.equal(r.retryAfterMs, 400); // 0.2 tokens after 100 ms; 0.8 more at 2/s = 400 ms
  assert.equal(tb.check('k', 500).allowed, true);
  // Over 10 s of continuous hammering, ~2/s get through
  let n = 0;
  for (let t = 1000; t < 11000; t += 10) if (tb.check('k', t).allowed) n++;
  assert.ok(n >= 19 && n <= 21, `${n} allowed in 10 s`);
});

test('keys are independent: one noisy client does not affect another', () => {
  const tb = new TokenBucket({ capacity: 2, refillPerSec: 1 });
  run(tb, [0, 0, 0], 'noisy');
  assert.equal(tb.check('quiet', 0).allowed, true);
});

test('local fallback splits the limit between gateways', () => {
  const l = localLimiterFor({ algorithm: 'sliding_log', limit: 10, windowMs: 1000 }, 1 / 2);
  assert.equal(run(l, [0, 1, 2, 3, 4, 5, 6]).filter(Boolean).length, 5);
});
