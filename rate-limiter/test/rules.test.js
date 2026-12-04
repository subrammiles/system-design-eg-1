import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DEFAULT_API_KEYS, DEFAULT_RULES, matchRules, policyHeader, resolve, validateRules } from '../src/shared/rules.js';

test('default rules are valid', () => {
  assert.doesNotThrow(() => validateRules(DEFAULT_RULES));
});

test('a request matches its specific rule AND the global rule', () => {
  const ids = matchRules(DEFAULT_RULES, { method: 'GET', path: '/api/orders/1' }).map((r) => r.id);
  assert.deepEqual(ids, ['orders', 'global']);
  assert.deepEqual(matchRules(DEFAULT_RULES, { method: 'GET', path: '/api/login' }).map((r) => r.id), ['global'], 'login rule is POST-only');
});

test('tiers: known API keys get their tier; unknown keys are treated as free, per IP', () => {
  const orders = DEFAULT_RULES.find((r) => r.id === 'orders');
  const pro = resolve(orders, { ip: '1.1.1.1', apiKey: 'key-pro-acme' }, DEFAULT_API_KEYS);
  assert.equal(pro.tier, 'pro');
  assert.equal(pro.policy.capacity, 50);
  assert.equal(pro.clientKey, 'key:key-pro-acme');
  const forged = resolve(orders, { ip: '1.1.1.1', apiKey: 'made-up' }, DEFAULT_API_KEYS);
  assert.equal(forged.tier, 'free');
  assert.equal(forged.clientKey, 'ip:1.1.1.1', 'random keys must not give a fresh bucket each time');
});

test('validation rejects bad rules instead of breaking the gateway', () => {
  assert.throws(() => validateRules([{ id: 'x', match: { pathPrefix: '/api' }, key: 'ip', algorithm: 'magic', limit: 1, windowMs: 1 }]), /unknown algorithm/);
  assert.throws(() => validateRules([{ id: 'x', match: { pathPrefix: '/api' }, key: 'ip', algorithm: 'fixed_window', limit: 0, windowMs: 1 }]), /positive/);
  assert.throws(() => validateRules([]), /non-empty/);
});

test('RateLimit-Policy header', () => {
  assert.equal(policyHeader({ algorithm: 'sliding_log', limit: 5, windowMs: 2000 }), '5;w=2');
  assert.equal(policyHeader({ algorithm: 'token_bucket', capacity: 5, refillPerSec: 2 }), '5;w=3');
});
