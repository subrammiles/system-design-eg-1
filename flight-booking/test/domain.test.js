import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildSeatMap, dynamicPrice, newPnr, refundFor, sellLimit, signQuote, verifyQuote } from '../src/domain/rules.js';
import { CircuitBreaker } from '../src/domain/circuitBreaker.js';

const DAY = 86_400_000;

test('seat map: ordered ordinals, cabins, window/aisle/middle', () => {
  const seats = buildSeatMap({ BUSINESS: { rows: [1, 2], letters: 'ACDF' }, ECONOMY: { rows: [3, 30], letters: 'ABCDEF' } });
  assert.equal(seats.length, 8 + 28 * 6);
  assert.deepEqual(seats.slice(0, 2).map((s) => [s.seat_no, s.ordinal, s.cabin]), [['1A', 0, 'BUSINESS'], ['1C', 1, 'BUSINESS']]);
  const row12 = Object.fromEntries(seats.filter((s) => s.row === 12).map((s) => [s.letter, s.position]));
  assert.deepEqual(row12, { A: 'WINDOW', B: 'MIDDLE', C: 'AISLE', D: 'AISLE', E: 'MIDDLE', F: 'WINDOW' });
  assert.equal(new Set(seats.map((s) => s.ordinal)).size, seats.length);
});

test('dynamic pricing: demand and time-to-departure', () => {
  const now = Date.now();
  const p = (sold, days) => dynamicPrice({ baseFare: 500000, sold, held: 0, capacity: 100, departsAt: new Date(now + days * DAY), now }).price;
  assert.equal(p(10, 20), 500000);       // quiet flight, 20 days out
  assert.equal(p(60, 20), 600000);       // 60% full -> x1.2
  assert.equal(p(95, 20), 1000000);      // almost full -> x2
  assert.equal(p(10, 45), 450000);       // early bird
  assert.equal(p(10, 1), 700000);        // last minute x1.4
  assert.ok(p(95, 1) > p(10, 45) * 3);
});

test('overbooking limit and refund policy', () => {
  assert.equal(sellLimit(168, 3), 173);
  assert.equal(sellLimit(20, 0), 20);
  const now = Date.now();
  assert.deepEqual(refundFor({ amount: 10000, departsAt: new Date(now + 5 * DAY), now }), { pct: 90, amount: 9000 });
  assert.deepEqual(refundFor({ amount: 10000, departsAt: new Date(now + 2 * DAY), now }), { pct: 75, amount: 7500 });
  assert.deepEqual(refundFor({ amount: 10000, departsAt: new Date(now + 3_600_000), now }), { pct: 0, amount: 0 });
});

test('PNR format and signed quotes', () => {
  assert.match(newPnr(), /^[A-HJ-NP-Z2-9]{6}$/);
  const q = signQuote({ flight_id: 1, price: 500000, exp: Date.now() + 1000 }, 'k');
  assert.equal(verifyQuote(q, 'k').price, 500000);
  assert.equal(verifyQuote(q, 'other'), null);
  assert.equal(verifyQuote(signQuote({ exp: Date.now() - 1 }, 'k'), 'k'), null);
  const [data] = q.split('.');
  const forged = `${Buffer.from(JSON.stringify({ flight_id: 1, price: 1, exp: Date.now() + 1000 })).toString('base64url')}.${q.split('.')[1]}`;
  assert.equal(verifyQuote(forged, 'k'), null, 'tampered price rejected');
  assert.ok(data);
});

test('circuit breaker: opens after failures, fails fast, half-opens, closes on success', async () => {
  let t = 0;
  const cb = new CircuitBreaker({ name: 'gds', threshold: 2, openMs: 1000, timeoutMs: 50, now: () => t });
  const fail = () => Promise.reject(new Error('down'));
  const slow = () => new Promise((r) => setTimeout(() => r('late'), 200));
  await assert.rejects(cb.call(fail));
  await assert.rejects(cb.call(slow), /timed out/);
  assert.equal(cb.state, 'OPEN');
  let called = false;
  await assert.rejects(cb.call(async () => { called = true; }), /open/);
  assert.equal(called, false, 'fails fast without calling the dependency');
  t = 1500;
  assert.equal(await cb.call(async () => 'ok'), 'ok');
  assert.equal(cb.state, 'CLOSED');
});
