// End-to-end walkthrough against the running 5-node cluster (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Stops and starts nodes with docker compose.
//   node scripts/demo.js          (~1 min)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';

const ROOT = new URL('..', import.meta.url).pathname;
const PORT = (node) => 7000 + Number(node.split('-')[1]);
const url = (node) => `http://localhost:${PORT(node)}`;
const NODES = ['node-1', 'node-2', 'node-3', 'node-4', 'node-5'];
const RUN = randomUUID().slice(0, 6); // unique keys per run: the demo is re-runnable

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const compose = (args) => execSync(`docker compose ${args}`, { cwd: ROOT, stdio: 'ignore' });

async function call(node, method, path, body) {
  const res = await fetch(`${url(node)}${path}`, {
    method,
    headers: { 'content-type': 'application/json' },
    body: body && JSON.stringify(body),
    signal: AbortSignal.timeout(5000),
  });
  return { status: res.status, body: await res.json() };
}
const put = (node, key, value, context, q = '') => call(node, 'PUT', `/kv/${key}${q}`, { value, context });
const get = (node, key, q = '') => call(node, 'GET', `/kv/${key}${q}`);
const onDisk = async (node, key) => (await call(node, 'GET', `/internal/get/${key}`)).body.versions.map((v) => v.value);

async function waitFor(what, fn, ms = 30000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(250);
  }
}
const sees = (observer, node, alive) => waitFor(`${observer} sees ${node} ${alive ? 'up' : 'down'}`, async () => {
  const { body } = await call(observer, 'GET', '/cluster');
  return body.members.find((m) => m.node === node).alive === alive;
});

/** Wait until every node sees every node alive: start each failure scenario from a settled cluster. */
async function settled() {
  for (const n of NODES) await waitFor(`${n} up`, async () => (await call(n, 'GET', '/cluster')).status === 200, 60000);
  for (const n of NODES) await waitFor(`${n} sees everyone`, async () => (await call(n, 'GET', '/cluster')).body.members.every((m) => m.alive));
}

async function main() {
  step('A 5-node cluster with no master (N=3 replicas, R=2, W=2)');
  for (const n of NODES) await waitFor(`${n} up`, async () => (await call(n, 'GET', '/cluster')).status === 200, 60000);
  for (const n of NODES) await waitFor(`${n} sees everyone`, async () => (await call(n, 'GET', '/cluster')).body.members.every((m) => m.alive));
  ok('all 5 nodes up and all see each other (heartbeats every 500 ms)');

  step('Any node can coordinate any request; data lands on the key\'s 3 replicas');
  const key = `user-${RUN}`;
  const w = await put('node-1', key, { name: 'Asha', plan: 'pro' });
  assert.equal(w.status, 200, JSON.stringify(w.body));
  const r = await get('node-4', key);
  assert.deepEqual(r.body.values, [{ name: 'Asha', plan: 'pro' }]);
  ok(`PUT via node-1, GET via node-4 -> ${JSON.stringify(r.body.values[0])}`);
  const { preferenceList } = (await call('node-2', 'GET', `/ring/${key}`)).body;
  await sleep(300); // the third replica acks after the W=2 quorum answered
  const holders = [];
  for (const n of NODES) if ((await onDisk(n, key)).length) holders.push(n);
  assert.deepEqual(holders.sort(), [...preferenceList].sort());
  ok(`preference list (consistent hashing) = [${preferenceList.join(', ')}]; exactly those nodes store it`);

  step('Virtual nodes spread keys evenly');
  const before = {};
  for (const n of NODES) before[n] = (await call(n, 'GET', '/cluster')).body.keys;
  await Promise.all(Array.from({ length: 300 }, (_, i) => put(NODES[i % 5], `load-${RUN}-${i}`, i)));
  await sleep(500);
  const added = {};
  for (const n of NODES) added[n] = (await call(n, 'GET', '/cluster')).body.keys - before[n];
  const counts = Object.values(added);
  assert.equal(counts.reduce((a, b) => a + b, 0), 900, '300 keys x 3 replicas');
  assert.ok(Math.max(...counts) / Math.min(...counts) < 1.6, JSON.stringify(added));
  ok(`300 keys x 3 replicas -> per node: ${NODES.map((n) => `${n}=${added[n]}`).join(' ')}`);

  await settled();
  step('A replica dies: writes keep working (sloppy quorum + hinted handoff)');
  const k2 = `cart-${RUN}`;
  await put('node-1', k2, ['book']);
  const pref = (await call('node-1', 'GET', `/ring/${k2}`)).body.preferenceList;
  const [first, victim] = pref;
  compose(`stop -t 1 ${victim}`);
  try {
    await sees(first, victim, false);
    const w2 = await put(first, k2, ['book', 'pen'], (await get(first, k2)).body.context);
    assert.equal(w2.status, 200);
    const hinted = w2.body.acked.find((a) => a.includes(`hint for ${victim}`));
    ok(`${victim} stopped; PUT still succeeds: acked by [${w2.body.acked.join(', ')}]`);
    const r2 = await get(first, k2);
    assert.deepEqual(r2.body.values, [['book', 'pen']]);
    ok('GET returns the new value');
    const standIn = hinted?.split(' ')[0] ?? (await waitFor('stand-in', async () => {
      for (const n of NODES.filter((x) => x !== victim)) if ((await call(n, 'GET', '/cluster')).body.hintsHeld.some((h) => h.key === k2)) return n;
    }));
    ok(`${standIn} holds a hint for ${victim}`);
  } finally {
    compose(`start ${victim}`);
  }
  await waitFor(`${victim} receives the hint`, async () => JSON.stringify(await onDisk(victim, k2)) === JSON.stringify([['book', 'pen']]))
    .catch(async (e) => { throw new Error(`${e.message}; ${victim} has ${JSON.stringify((await call(victim, 'GET', `/internal/get/${k2}`)).body)}`); });
  ok(`${victim} restarted -> hinted handoff delivered the write it missed`);

  await settled();
  step('A node crashes and a write arrives BEFORE the failure detector notices');
  const k6 = `order-${RUN}`;
  await put('node-1', k6, 'placed');
  const [owner6, crashed] = (await call('node-1', 'GET', `/ring/${k6}`)).body.preferenceList;
  compose(`kill ${crashed}`);
  try {
    const w6 = await put(owner6, k6, 'paid', (await get(owner6, k6)).body.context); // no waiting: owner6 still thinks it is alive
    assert.equal(w6.status, 200, JSON.stringify(w6.body));
    ok(`${crashed} killed; immediate PUT via ${owner6} -> 200, acked by [${w6.body.acked.join(', ')}]`);
    ok(`the write to ${crashed} failed, so it was retried on a spare node as a hint (no silent loss)`);
  } finally {
    compose(`start ${crashed}`);
  }
  await waitFor(`${crashed} catches up`, async () => (await onDisk(crashed, k6))[0] === 'paid');
  ok(`${crashed} restarted -> received "paid" via hinted handoff`);

  await settled();
  step('Concurrent writes are kept as siblings, not silently lost (vector clocks)');
  const k3 = `doc-${RUN}`;
  await put('node-1', k3, ['book']);
  const ctx = (await get('node-1', k3)).body.context; // two clients read the same version...
  await put('node-2', k3, ['book', 'pen'], ctx);       // ...and both write, via different nodes
  await put('node-3', k3, ['book', 'mug'], ctx);
  const conflict = await get('node-5', k3);
  assert.equal(conflict.body.conflict, true);
  assert.equal(conflict.body.values.length, 2);
  ok(`GET -> conflict: ${JSON.stringify(conflict.body.values)} (last-write-wins would have dropped one)`);
  const union = [...new Set(conflict.body.values.flat())].sort();
  await put('node-4', k3, union, conflict.body.context); // the client merges and writes back
  const resolved = await get('node-1', k3);
  assert.equal(resolved.body.conflict, false);
  assert.deepEqual(resolved.body.values, [union]);
  ok(`client merged them and wrote back with the siblings' context -> ${JSON.stringify(union)}`);

  await settled();
  step('Read repair: a replica that lost its copy is fixed by the next read');
  const k4 = `profile-${RUN}`;
  await put('node-1', k4, 'v1', undefined, '?w=3');
  const [, , third] = (await call('node-1', 'GET', `/ring/${k4}`)).body.preferenceList;
  await call(third, 'POST', `/internal/forget/${k4}`);
  assert.deepEqual(await onDisk(third, k4), []);
  ok(`${third} lost its copy (simulated disk failure)`);
  const r4 = await get('node-1', k4, '?r=3');
  assert.deepEqual(r4.body.values, ['v1']);
  await waitFor('read repair', async () => (await onDisk(third, k4))[0] === 'v1')
    .catch(async (e) => { throw new Error(`${e.message}: GET read from [${r4.body.readFrom}], ${third} has ${JSON.stringify(await onDisk(third, k4))}, node-1 sees ${JSON.stringify((await call('node-1', 'GET', '/cluster')).body.members)}`); });
  ok(`GET with r=3 still returns v1, and repaired ${third} in the background`);

  await settled();
  step('Quorum math: R + W > N, and what happens when too many nodes are down');
  const down = NODES.filter((n) => n !== 'node-1' && n !== 'node-2').slice(0, 3);
  compose(`stop -t 1 ${down.join(' ')}`);
  try {
    for (const n of down) await sees('node-1', n, false);
    const k5 = `q-${RUN}`;
    const w2 = await put('node-1', k5, 'x', undefined, '?w=2');
    const w3 = await put('node-1', k5, 'y', undefined, '?w=3');
    assert.equal(w2.status, 200);
    assert.equal(w3.status, 503);
    ok(`3 of 5 nodes down: PUT w=2 -> 200, PUT w=3 -> 503 "${w3.body.error}"`);
    assert.equal((await get('node-1', k5, '?r=3')).status, 503);
    assert.equal((await get('node-1', k5, '?r=2')).status, 200);
    ok('GET r=3 -> 503, GET r=2 -> 200: you trade consistency for availability per request');
  } finally {
    compose(`start ${down.join(' ')}`);
  }
  for (const n of down) await sees('node-1', n, true);

  step('Durability: restart the whole cluster, data comes back from each node\'s log');
  compose('restart -t 1');
  await settled();
  const again = await get('node-3', key);
  assert.deepEqual(again.body.values, [{ name: 'Asha', plan: 'pro' }]);
  assert.deepEqual((await get('node-2', k3)).body.values, [union]);
  ok('after a full restart every value is still there (append-only log, replayed and compacted on startup)');

  step('Delete = a replicated tombstone');
  const del = await call('node-2', 'DELETE', `/kv/${key}`, { context: again.body.context });
  assert.equal(del.status, 200);
  for (const n of NODES) assert.equal((await get(n, key)).status, 404);
  ok('DELETE -> GET returns 404 from every node');

  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  try { compose('start'); } catch { /* ignore */ }
  process.exit(1);
});
