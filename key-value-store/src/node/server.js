// One storage node. Every node runs the same code; any node can coordinate any request.
//
// Client API (send it to ANY node):
//   PUT    /kv/:key   { value, context? }  ?w=   -> { context }
//   GET    /kv/:key                        ?r=   -> { values: [...], context }   (2+ values = conflict siblings)
//   DELETE /kv/:key   { context? }                -> tombstone
//   GET    /ring/:key   where a key lives          GET /cluster   this node's view of who is alive
//
// Internal API (node to node): /internal/put, /internal/get/:key, /internal/ping
import express from 'express';
import { Ring, replicaTargets } from '../shared/ring.js';
import { covers, decodeContext, encodeContext, merge, reconcile } from '../shared/vclock.js';
import { Storage } from './storage.js';

const SELF = process.env.NODE_ID ?? 'node-1';
const PEERS = Object.fromEntries((process.env.PEERS ?? `${SELF}=http://localhost:7000`).split(',').map((p) => p.split('=')));
const N = Number(process.env.N ?? 3);
const R = Number(process.env.R ?? 2);
const W = Number(process.env.W ?? 2);
const PORT = Number(process.env.PORT ?? 7000);
const RPC_TIMEOUT_MS = 800;

const ring = new Ring(Object.keys(PEERS), Number(process.env.VNODES ?? 100));
const store = new Storage(process.env.DATA_DIR ?? '/data', SELF);

// ---------------------------------------------------------------- failure detection
// Every node pings every other node twice a second; a peer silent for 1.5 s is considered down.
// (Real systems use gossip, so each node talks to a few random peers instead of all of them,
// and a phi-accrual detector instead of a fixed timeout.)
const lastSeen = Object.fromEntries(Object.keys(PEERS).map((n) => [n, Date.now()]));
const isAlive = (node) => node === SELF || Date.now() - lastSeen[node] < 1500;
setInterval(() => {
  for (const node of Object.keys(PEERS)) {
    if (node === SELF) continue;
    rpc(node, 'GET', '/internal/ping').then(() => { lastSeen[node] = Date.now(); }).catch(() => {});
  }
}, 500).unref();

async function rpc(node, method, path, body) {
  if (node === SELF && path.startsWith('/internal/')) return local(method, path, body); // skip the network hop
  const res = await fetch(`${PEERS[node]}${path}`, {
    method,
    headers: { 'content-type': 'application/json' },
    body: body && JSON.stringify(body),
    signal: AbortSignal.timeout(RPC_TIMEOUT_MS),
  });
  if (!res.ok) throw new Error(`${node} ${path} -> ${res.status}`);
  return res.json();
}

async function local(method, path, body) {
  if (path === '/internal/put') return internalPut(body);
  if (path.startsWith('/internal/get/')) return { versions: store.readable(decodeURIComponent(path.slice(14))) };
  return { ok: true };
}

async function internalPut({ key, versions, hintFor }) {
  if (hintFor && hintFor !== SELF) await store.addHint(hintFor, key, versions);
  else await store.put(key, versions);
  return { ok: true };
}

// ---------------------------------------------------------------- hinted handoff
// Every second, hand each hint to its real owner if the owner is back, then drop it.
setInterval(async () => {
  for (const { target, key, versions } of [...store.hints.values()]) {
    if (!isAlive(target)) continue;
    try {
      await rpc(target, 'POST', '/internal/put', { key, versions });
      await store.removeHint(target, key);
      console.log(`[${SELF}] hinted handoff: delivered "${key}" to ${target}`);
    } catch { /* still unreachable: try again next round */ }
  }
}, 1000).unref();

// ---------------------------------------------------------------- coordinator logic

/**
 * Send to every target at once.
 *   done  resolves as soon as `need` replicas succeed (the client gets its answer),
 *         rejects as soon as that has become impossible;
 *   all   settles when every replica has answered (used for read repair).
 * Note: a write that fails its quorum may still have been stored on some replicas. The client
 * gets an error, but a later read can see the value: quorum systems don't roll back.
 */
function quorum(targets, need, call) {
  const calls = targets.map((t) => call(t).then((r) => ({ ...t, r })));
  const done = new Promise((resolve, reject) => {
    if (targets.length < need) return reject(new Error(`only ${targets.length} healthy replicas, quorum needs ${need}`));
    if (need === 0) return resolve([]);
    const ok = []; let failed = 0;
    for (const c of calls) {
      c.then((v) => { ok.push(v); if (ok.length === need) resolve([...ok]); },
        () => { failed++; if (targets.length - failed < need) reject(new Error(`quorum not reached: ${ok.length}/${need} replicas answered`)); });
    }
  });
  return { done, all: Promise.allSettled(calls) };
}

async function coordinatePut(key, versions, w) {
  const targets = replicaTargets(ring, key, N, isAlive);
  // Spare nodes further along the ring, for replica writes that fail.
  const spares = ring.walk(key).filter((n) => isAlive(n) && !targets.some((t) => t.node === n));
  const send = (t) => rpc(t.node, 'POST', '/internal/put', { key, versions, hintFor: t.hintFor });
  // If a replica write fails (the failure detector hasn't noticed the node is dead yet, or the
  // stand-in itself is down), retry on the next spare node, as a hint for the intended owner.
  // Without this, a write that still reaches W replicas leaves the failed one stale, with no
  // hint to repair it later.
  const sendOrHint = (t) => send(t).catch(async (err) => {
    const intended = t.hintFor ?? t.node;
    while (spares.length) {
      const spare = spares.shift();
      try { return await send({ node: spare, hintFor: intended }).then((r) => ({ ...r, via: spare })); } catch { /* next spare */ }
    }
    throw err;
  });
  const ok = await quorum(targets, w, sendOrHint).done;
  return { acked: ok.map((o) => (o.r.via ? `${o.r.via} (hint for ${o.hintFor ?? o.node})` : o.hintFor ? `${o.node} (hint for ${o.hintFor})` : o.node)) };
}

async function coordinateGet(key, r) {
  const targets = replicaTargets(ring, key, N, isAlive);
  const q = quorum(targets, r, (t) => rpc(t.node, 'GET', `/internal/get/${encodeURIComponent(key)}`));
  const ok = await q.done;
  const merged = reconcile(ok.flatMap((o) => o.r.versions));

  // READ REPAIR, in the background: once every replica has answered, push the merged result
  // to any replica that is missing it or holds an older version.
  q.all.then((results) => {
    const answered = results.filter((x) => x.status === 'fulfilled').map((x) => x.value);
    const latest = reconcile(answered.flatMap((a) => a.r.versions));
    for (const a of answered) {
      if (covers(a.r.versions, latest)) continue;
      rpc(a.node, 'POST', '/internal/put', { key, versions: latest, hintFor: a.hintFor })
        .then(() => console.log(`[${SELF}] read repair: updated "${key}" on ${a.node}`)).catch(() => {});
    }
  });
  return { merged, from: ok.map((o) => o.node) };
}

// ---------------------------------------------------------------- HTTP
const app = express();
app.use(express.json({ limit: '1mb' }));

app.get('/internal/ping', (_req, res) => res.json({ ok: true, node: SELF }));
app.post('/internal/put', async (req, res) => res.json(await internalPut(req.body)));
app.get('/internal/get/:key', (req, res) => res.json({ versions: store.readable(req.params.key), node: SELF }));
// Demo only: lose this replica's copy of a key, to show read repair restoring it.
app.post('/internal/forget/:key', async (req, res) => { await store.forget(req.params.key); res.json({ ok: true }); });

const level = (q, def) => Math.max(0, Math.min(N, Number.isInteger(Number(q)) && q !== undefined ? Number(q) : def));

app.put('/kv/:key', async (req, res) => {
  if (req.body?.value === undefined) return res.status(400).json({ error: 'body must be { value, context? }' });
  // New clock = everything the client had seen (context) + one tick of THIS node's counter.
  const vc = merge(decodeContext(req.body.context), { [SELF]: store.nextCounter() });
  try {
    const { acked } = await coordinatePut(req.params.key, [{ value: req.body.value, vc }], level(req.query.w, W));
    res.json({ ok: true, coordinator: SELF, acked, context: encodeContext(vc) });
  } catch (err) {
    res.status(503).json({ error: err.message, coordinator: SELF });
  }
});

app.delete('/kv/:key', async (req, res) => {
  // A delete is a write of a tombstone, so it replicates and wins over older versions like any write.
  const vc = merge(decodeContext(req.body?.context), { [SELF]: store.nextCounter() });
  try {
    await coordinatePut(req.params.key, [{ value: null, deleted: true, vc }], level(req.query.w, W));
    res.json({ ok: true, coordinator: SELF });
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

app.get('/kv/:key', async (req, res) => {
  try {
    const { merged, from } = await coordinateGet(req.params.key, level(req.query.r, R));
    const live = merged.filter((v) => !v.deleted);
    const context = encodeContext(merge(...merged.map((v) => v.vc)));
    if (!live.length) return res.status(404).json({ error: 'not found', coordinator: SELF, context });
    res.json({ key: req.params.key, values: live.map((v) => v.value), conflict: live.length > 1, context, coordinator: SELF, readFrom: from });
  } catch (err) {
    res.status(503).json({ error: err.message, coordinator: SELF });
  }
});

app.get('/ring/:key', (req, res) => res.json({
  key: req.params.key,
  preferenceList: ring.preferenceList(req.params.key, N),
  targetsNow: replicaTargets(ring, req.params.key, N, isAlive),
}));

app.get('/cluster', (_req, res) => res.json({
  node: SELF, N, R, W,
  members: Object.keys(PEERS).map((n) => ({ node: n, alive: isAlive(n) })),
  keys: store.data.size,
  hintsHeld: [...store.hints.values()].map((h) => ({ key: h.key, for: h.target })),
}));

const recovered = await store.open();
app.listen(PORT, () => console.log(`[${SELF}] listening on :${PORT} (N=${N} R=${R} W=${W}); recovered ${recovered.keys} keys, ${recovered.hints} hints from the log`));
