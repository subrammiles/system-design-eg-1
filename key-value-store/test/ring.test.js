import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Ring, replicaTargets } from '../src/shared/ring.js';

const nodes = ['node-1', 'node-2', 'node-3', 'node-4', 'node-5'];
const keys = Array.from({ length: 20000 }, (_, i) => `user:${i}`);

test('preference list: N distinct nodes, deterministic', () => {
  const ring = new Ring(nodes);
  for (const k of keys.slice(0, 500)) {
    const p = ring.preferenceList(k, 3);
    assert.equal(new Set(p).size, 3);
    assert.deepEqual(p, new Ring(nodes).preferenceList(k, 3), 'every node computes the same placement');
  }
});

test('virtual nodes spread load evenly; one token per node does not', () => {
  const spread = (ring) => {
    const c = Object.fromEntries(nodes.map((n) => [n, 0]));
    for (const k of keys) c[ring.preferenceList(k, 1)[0]]++;
    const v = Object.values(c);
    return Math.max(...v) / Math.min(...v);
  };
  const withVnodes = spread(new Ring(nodes, 100));
  const without = spread(new Ring(nodes, 1));
  assert.ok(withVnodes < 1.35, `max/min load with 100 vnodes = ${withVnodes.toFixed(2)}`);
  assert.ok(without > withVnodes, `1 vnode: ${without.toFixed(2)} vs 100 vnodes: ${withVnodes.toFixed(2)}`);
});

test('adding a node moves only ~1/6 of keys (hash % n would move ~5/6)', () => {
  const before = new Ring(nodes);
  const after = new Ring([...nodes, 'node-6']);
  const moved = keys.filter((k) => before.preferenceList(k, 1)[0] !== after.preferenceList(k, 1)[0]);
  const frac = moved.length / keys.length;
  assert.ok(frac > 0.1 && frac < 0.25, `${(frac * 100).toFixed(1)}% moved`);
  assert.ok(moved.every((k) => after.preferenceList(k, 1)[0] === 'node-6'), 'keys only move TO the new node');
  const modMoved = keys.filter((k, i) => i % 5 !== i % 6).length / keys.length;
  assert.ok(modMoved > 0.8, `hash % n would move ${(modMoved * 100).toFixed(0)}%`);
});

test('sloppy quorum: a dead replica is replaced by the next healthy node, with a hint', () => {
  const ring = new Ring(nodes);
  const key = 'cart:42';
  const [a, b, c, d] = ring.walk(key);
  const targets = replicaTargets(ring, key, 3, (n) => n !== b);
  assert.deepEqual(targets, [{ node: a }, { node: c }, { node: d, hintFor: b }]);
  const allButOne = replicaTargets(ring, key, 3, (n) => n === a);
  assert.deepEqual(allButOne, [{ node: a }], 'not enough healthy nodes: fewer targets, the quorum will fail');
});
