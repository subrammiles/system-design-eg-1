import { test } from 'node:test';
import assert from 'node:assert/strict';
import { compare, covers, decodeContext, encodeContext, merge, reconcile } from '../src/shared/vclock.js';

test('compare: before / after / equal / concurrent', () => {
  assert.equal(compare({ a: 1 }, { a: 2 }), 'before');
  assert.equal(compare({ a: 2, b: 1 }, { a: 2 }), 'after');
  assert.equal(compare({ a: 1 }, { a: 1 }), 'equal');
  assert.equal(compare({ a: 2 }, { a: 1, b: 1 }), 'concurrent');
});

test('reconcile: newer replaces older; concurrent writes become siblings', () => {
  const v1 = { value: 'v1', vc: { a: 1 } };
  const v2 = { value: 'v2', vc: { a: 2 } };          // client read v1, wrote v2
  assert.deepEqual(reconcile([v1, v2]), [v2]);
  assert.deepEqual(reconcile([v2, v1]), [v2], 'order of arrival does not matter');
  const x = { value: 'x', vc: { a: 2, b: 1 } };       // two clients both read v2 and wrote,
  const y = { value: 'y', vc: { a: 2, c: 1 } };       // through different coordinators
  assert.deepEqual(reconcile([v1, v2, x, y]).map((v) => v.value).sort(), ['x', 'y']);
  // The client resolves: it writes with the merged context of both siblings, which dominates them.
  const resolved = { value: 'x+y', vc: merge(x.vc, y.vc, { a: 3 }) };
  assert.deepEqual(reconcile([x, y, resolved]), [resolved]);
});

test('covers: is a replica already up to date?', () => {
  const latest = [{ value: 'n', vc: { a: 3 } }];
  assert.equal(covers([{ value: 'o', vc: { a: 1 } }], latest), false);
  assert.equal(covers(latest, latest), true);
  assert.equal(covers([], latest), false);
});

test('context round-trips', () => {
  const vc = { 'node-1': 4, 'node-3': 2 };
  assert.deepEqual(decodeContext(encodeContext(vc)), vc);
  assert.deepEqual(decodeContext(undefined), {});
});
