// Dispatch: the two-stage, "just-in-time" matcher (run 2+ instances).
//
// STAGE 1 (consumer <-> restaurant) happened at order time. STAGE 2 (restaurant <-> courier):
//
//   PLANNER (one leader at a time, PG advisory lock; any instance can take over)
//     dispatch_queue holds accepted orders until  ready_at - PICKUP_LEAD  ("just in time": a courier
//     sent at accept time would wait 20 min at the counter). When an order falls due it is BATCHED
//     with queued orders from the same restaurant that will be ready within 5 min and go to drops
//     within 2 km (courier capacity 2) -> one DELIVERY -> DELIVERY_REQUESTED on dispatch-events,
//     keyed by the restaurant's H3 res-6 zone.
//
//   MATCHER (Kafka consumer group: each zone partition has exactly one owner)
//     1. candidates  couriers in H3 res-8 rings 1 -> 2 -> 4 around the restaurant (Redis cell sets)
//     2. filter      AVAILABLE, fresh ping (< 30 s), not already asked
//     3. ETA         road-network A* courier -> restaurant for the 10 nearest
//     4. score       proximity + arrive-when-food-is-ready + vehicle fit + rating + fairness
//     5. offer       top 3 at once; FIRST ACCEPT WINS (conditional updates in one transaction)
//     6. no takers   next round ... after 4 rounds the market is flagged SCARCE: discovery contracts
//                    its radius (fewer far-away orders) and surge rises; matching keeps retrying
//                    (the food is already cooking - giving up is not an option)
import { gridDisk, latLngToCell } from 'h3-js';
import { randomBytes } from 'node:crypto';
import { createPg, createRedis, kafka, loadGraph, outbox, retry, sleep, tracer, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { haversine } from '../shared/geo.js';
import { pushToUser } from '../shared/push.js';
import { canBatch, courierScore, orderStops } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const redis = createRedis();
const graph = await loadGraph(pool);
const trace = tracer(redis, `dispatch(${config.instanceId})`);
const D = config.dispatch;
const live = new Map(); // delivery_id -> {round, offered:Set, excluded:Set, timer, traceId}
const stats = { planned: 0, batched: 0, requests: 0, matched: 0, offers: 0, late_accepts: 0, scarce: 0 };
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const onErr = (err) => console.error('[dispatch]', err.message);
const id = () => `dlv_${randomBytes(6).toString('hex')}`;

function etaSeconds(from, to) {
  const a = graph.nearestNode(from.lat, from.lon); const b = graph.nearestNode(to.lat, to.lon);
  if (!a || !b) return Infinity;
  if (a.index === b.index) return 30;
  const r = graph.route(a.index, b.index, { mode: 'fastest' });
  return r ? Math.round(r.cost * 1.2) : Infinity;
}

// ================================================================ planner: JIT release + batching
async function planOnce() {
  const created = await withTx(pool, async (c) => {
    const due = (await c.query(
      `SELECT o.* FROM dispatch_queue q JOIN orders o USING (order_id) WHERE q.due_at <= now() ORDER BY q.due_at LIMIT 20 FOR UPDATE OF q SKIP LOCKED`)).rows;
    const out = [];
    const taken = new Set();
    for (const o of due) {
      if (taken.has(o.order_id)) continue;
      if (!['ACCEPTED', 'PREPARING', 'READY'].includes(o.status)) { await c.query('DELETE FROM dispatch_queue WHERE order_id = $1', [o.order_id]); continue; }
      // Batch: other queued orders from this restaurant (due or not yet) that fit with this one.
      const mates = (await c.query(
        `SELECT o.* FROM dispatch_queue q JOIN orders o USING (order_id)
          WHERE o.restaurant_id = $1 AND o.order_id <> $2 AND o.status IN ('ACCEPTED', 'PREPARING', 'READY')
          ORDER BY o.ready_at FOR UPDATE OF q SKIP LOCKED`, [o.restaurant_id, o.order_id])).rows
        .filter((m) => !taken.has(m.order_id) && canBatch(o, m, D)).slice(0, D.courierCapacity - 1);
      const group = [o, ...mates];
      group.forEach((g) => taken.add(g.order_id));
      const r = (await c.query('SELECT lat, lon FROM restaurants WHERE restaurant_id = $1', [o.restaurant_id])).rows[0];
      const zone = latLngToCell(r.lat, r.lon, config.h3.zoneRes);
      const did = id();
      await c.query(`INSERT INTO deliveries (delivery_id, restaurant_id, order_ids, zone, status, trace_id) VALUES ($1, $2, $3, $4, 'MATCHING', $5)`,
        [did, o.restaurant_id, group.map((g) => g.order_id), zone, o.trace_id]);
      await c.query('UPDATE orders SET delivery_id = $2 WHERE order_id = ANY($1)', [group.map((g) => g.order_id), did]);
      await c.query('DELETE FROM dispatch_queue WHERE order_id = ANY($1)', [group.map((g) => g.order_id)]);
      await outbox(c, config.topics.dispatch, zone, { type: 'DELIVERY_REQUESTED', delivery_id: did }, o.trace_id);
      out.push({ did, zone, group, traceId: o.trace_id });
    }
    return out;
  });
  for (const d of created) {
    stats.planned++;
    if (d.group.length > 1) stats.batched++;
    await redis.set(`delivery:${d.did}:zone`, d.zone, 'EX', 86_400);
    const readyIn = Math.round((Math.max(...d.group.map((g) => new Date(g.ready_at).getTime())) - Date.now()) / 1000);
    await trace(d.traceId, 'dispatch.planned', { delivery_id: d.did, orders: d.group.length, ready_in_s: readyIn });
    if (d.group.length > 1) log(`[planner] batched ${d.group.map((g) => g.order_id).join(' + ')} -> ${d.did}`);
  }
}
(async () => {
  const session = await pool.connect();
  while (!(await session.query('SELECT pg_try_advisory_lock(7070) AS ok')).rows[0].ok) await sleep(2000);
  log('[planner] leader');
  for (;;) {
    try { await planOnce(); } catch (err) { onErr(err); }
    await sleep(500);
  }
})();

// ================================================================ matcher
async function candidates(restaurant, excluded) {
  const center = latLngToCell(restaurant.lat, restaurant.lon, config.h3.cellRes);
  for (const k of D.rings) {
    const cells = gridDisk(center, k);
    const ids = (await redis.sunion(...cells.map((c) => `cell:${c}`))).filter((x) => !excluded.has(x));
    const pipe = redis.pipeline();
    for (const x of ids) pipe.hgetall(`courier:${x}`);
    const states = (await pipe.exec()).map(([, v]) => v);
    const now = Date.now();
    const eligible = ids.map((x, i) => ({ id: x, ...states[i] }))
      .filter((c) => c.status === 'AVAILABLE' && now - Number(c.ts ?? 0) < config.location.staleSeconds * 1000
        && haversine(Number(c.lat), Number(c.lon), restaurant.lat, restaurant.lon) <= D.maxPickupM);
    if (eligible.length >= D.batchSize || k === D.rings.at(-1)) return { ring: k, eligible };
  }
  return { ring: 0, eligible: [] };
}

async function runRound(did) {
  const st = live.get(did);
  if (!st) return;
  const d = (await pool.query('SELECT * FROM deliveries WHERE delivery_id = $1', [did])).rows[0];
  if (!d || d.status !== 'MATCHING') return finish(did);
  const orders = (await pool.query(`SELECT * FROM orders WHERE order_id = ANY($1) AND status IN ('ACCEPTED', 'PREPARING', 'READY')`, [d.order_ids])).rows;
  if (!orders.length) {
    await pool.query(`UPDATE deliveries SET status = 'CANCELLED', updated_at = now() WHERE delivery_id = $1 AND status = 'MATCHING'`, [did]);
    return finish(did);
  }
  const r = (await pool.query('SELECT name, lat, lon FROM restaurants WHERE restaurant_id = $1', [d.restaurant_id])).rows[0];
  st.round++;
  await pool.query('UPDATE deliveries SET round = $2, updated_at = now() WHERE delivery_id = $1', [did, st.round]);
  if (st.round > D.maxRounds) {
    // Nobody nearby (or nobody willing): flag the market as scarce (discovery shrinks its radius,
    // surge rises), then start over with everyone eligible again a little later.
    stats.scarce++;
    const market = latLngToCell(r.lat, r.lon, config.h3.marketRes);
    const m = redis.multi();
    for (const c of gridDisk(market, 1)) m.set(`scarce:${c}`, '1', 'EX', 120); // the market + its 6 neighbours (~3 km)
    await m.exec();
    if (!st.toldScarce) {
      st.toldScarce = true;
      for (const o of orders) await pushToUser(redis, o.consumer_id, { type: 'order_update', order_id: o.order_id, status: o.status, text: 'Couriers are busy nearby - we are still looking for one' });
    }
    await trace(st.traceId, 'dispatch.scarce', { delivery_id: did, market });
    st.round = 0;
    st.excluded = new Set(st.rejected);
    st.timer = setTimeout(() => runRound(did).catch(onErr), 5000);
    return undefined;
  }
  const { ring, eligible } = await candidates(r, st.excluded);
  if (!eligible.length) {
    await trace(st.traceId, 'dispatch.no_candidates', { delivery_id: did, round: st.round });
    st.timer = setTimeout(() => runRound(did).catch(onErr), 2000);
    return undefined;
  }
  const readyAt = Math.max(...orders.map((o) => new Date(o.ready_at).getTime()));
  const farthestDrop = Math.max(...orders.map((o) => haversine(r.lat, r.lon, o.drop_lat, o.drop_lon)));
  const nearest = eligible.map((c) => ({ ...c, straight: haversine(Number(c.lat), Number(c.lon), r.lat, r.lon) }))
    .sort((a, b) => a.straight - b.straight).slice(0, D.etaCandidates);
  const hourAgo = Date.now() - 3_600_000;
  const ranked = [];
  for (const c of nearest) {
    const eta = etaSeconds({ lat: Number(c.lat), lon: Number(c.lon) }, r);
    if (!Number.isFinite(eta)) continue;
    const recent = await redis.zcount(`courier:${c.id}:recent`, hourAgo, '+inf');
    ranked.push({ ...c, eta, score: courierScore({ etaS: eta, secondsUntilReady: (readyAt - Date.now()) / 1000, vehicle: c.vehicle, rating: Number(c.rating ?? 4.5),
      recentDeliveries: recent, orders: orders.length, dropDistanceM: farthestDrop }) });
  }
  ranked.sort((a, b) => b.score - a.score);
  const batch = ranked.slice(0, D.batchSize);
  await withTx(pool, async (c) => {
    for (const x of batch) {
      await c.query(`INSERT INTO delivery_offers (delivery_id, courier_id, round, eta_s, score, status) VALUES ($1, $2, $3, $4, $5, 'OFFERED')
                     ON CONFLICT (delivery_id, courier_id) DO UPDATE SET round = EXCLUDED.round, status = 'OFFERED', eta_s = EXCLUDED.eta_s, score = EXCLUDED.score`,
      [did, x.id, st.round, x.eta, x.score]);
    }
  });
  const pay = 3000 + orders.length * 1500 + Math.round(farthestDrop / 100) * 10; // courier earnings shown on the offer
  for (const x of batch) {
    st.offered.add(x.id);
    st.excluded.add(x.id);
    stats.offers++;
    await pushToUser(redis, x.id, {
      type: 'delivery_offer', delivery_id: did, restaurant: r, orders: orders.length, drops: orders.map((o) => ({ lat: o.drop_lat, lon: o.drop_lon })),
      pickup_eta_s: x.eta, food_ready_in_s: Math.round((readyAt - Date.now()) / 1000), pay, expires_in_ms: D.offerTimeoutMs, trace_id: st.traceId,
    });
  }
  await trace(st.traceId, 'dispatch.offered', { delivery_id: did, round: st.round, ring, candidates: eligible.length,
    offered: batch.map((x) => ({ courier: x.id, eta_s: x.eta, score: x.score })) });
  st.timer = setTimeout(() => expireRound(did).catch(onErr), D.offerTimeoutMs);
  return undefined;
}

async function expireRound(did) {
  const st = live.get(did);
  if (!st) return;
  await pool.query(`UPDATE delivery_offers SET status = 'EXPIRED' WHERE delivery_id = $1 AND status = 'OFFERED'`, [did]);
  for (const x of st.offered) await pushToUser(redis, x, { type: 'offer_withdrawn', delivery_id: did, reason: 'timeout' });
  st.offered.clear();
  await runRound(did);
}
function finish(did) {
  const st = live.get(did);
  if (st) clearTimeout(st.timer);
  live.delete(did);
}

async function onRequested(e, traceId) {
  stats.requests++;
  if (live.has(e.delivery_id)) return;
  const d = (await pool.query('SELECT status, trace_id FROM deliveries WHERE delivery_id = $1', [e.delivery_id])).rows[0];
  if (d?.status !== 'MATCHING') return;
  const rejected = (await pool.query(`SELECT courier_id FROM delivery_offers WHERE delivery_id = $1 AND status = 'REJECTED'`, [e.delivery_id])).rows.map((x) => x.courier_id);
  live.set(e.delivery_id, { round: 0, offered: new Set(), excluded: new Set(rejected), rejected, timer: null, traceId: traceId ?? d.trace_id });
  await trace(traceId ?? d.trace_id, e.rematch ? 'dispatch.rematch' : 'dispatch.received', { delivery_id: e.delivery_id });
  await runRound(e.delivery_id);
}

async function onResponse(e) {
  const st = live.get(e.delivery_id);
  if (!e.accept) {
    await pool.query(`UPDATE delivery_offers SET status = 'REJECTED' WHERE delivery_id = $1 AND courier_id = $2 AND status = 'OFFERED'`, [e.delivery_id, e.courier_id]);
    if (st) {
      st.rejected.push(e.courier_id);
      st.offered.delete(e.courier_id);
      if (!st.offered.size) { clearTimeout(st.timer); await runRound(e.delivery_id); }
    }
    return;
  }
  // FIRST ACCEPT WINS - enforced by conditional updates in one transaction (plus a unique index).
  const won = await withTx(pool, async (c) => {
    const offer = (await c.query(`SELECT * FROM delivery_offers WHERE delivery_id = $1 AND courier_id = $2 AND status = 'OFFERED' FOR UPDATE`, [e.delivery_id, e.courier_id])).rows[0];
    if (!offer) return null;
    const cr = await c.query(`UPDATE couriers SET status = 'BUSY', version = version + 1 WHERE courier_id = $1 AND status = 'AVAILABLE'`, [e.courier_id]);
    if (!cr.rowCount) return null;
    const d = (await c.query(`UPDATE deliveries SET status = 'ASSIGNED', courier_id = $2, updated_at = now() WHERE delivery_id = $1 AND status = 'MATCHING' RETURNING *`,
      [e.delivery_id, e.courier_id])).rows[0];
    if (!d) throw Object.assign(new Error('delivery no longer matching'), { lost: true });
    await c.query(`UPDATE delivery_offers SET status = CASE WHEN courier_id = $2 THEN 'ACCEPTED' ELSE 'WITHDRAWN' END WHERE delivery_id = $1 AND status = 'OFFERED'`, [e.delivery_id, e.courier_id]);
    const orders = (await c.query(`UPDATE orders SET courier_id = $2 WHERE order_id = ANY($1) AND status IN ('ACCEPTED', 'PREPARING', 'READY') RETURNING *`, [d.order_ids, e.courier_id])).rows;
    for (const o of orders) await outbox(c, config.topics.orders, o.order_id, { type: 'COURIER_ASSIGNED', order_id: o.order_id, consumer_id: o.consumer_id, courier_id: e.courier_id, delivery_id: d.delivery_id, eta_s: offer.eta_s }, o.trace_id);
    return { d, orders, eta: offer.eta_s };
  }).catch((err) => { if (err.lost || err.code === '23505') return null; throw err; });

  if (!won) {
    stats.late_accepts++;
    await pushToUser(redis, e.courier_id, { type: 'offer_closed', delivery_id: e.delivery_id, text: 'Another courier took this one' });
    return;
  }
  stats.matched++;
  const others = st ? [...st.offered].filter((x) => x !== e.courier_id) : [];
  finish(e.delivery_id);
  const r = (await pool.query('SELECT restaurant_id, name, lat, lon FROM restaurants WHERE restaurant_id = $1', [won.d.restaurant_id])).rows[0];
  const stops = orderStops(r, won.orders.map((o) => ({ order_id: o.order_id, lat: o.drop_lat, lon: o.drop_lon })));
  await redis.hset(`courier:${e.courier_id}`, { status: 'BUSY', delivery_id: won.d.delivery_id, orders: won.orders.map((o) => o.order_id).join(','),
    phase: 'TO_RESTAURANT', r_lat: r.lat, r_lon: r.lon, drops: JSON.stringify(Object.fromEntries(stops.map((s) => [s.order_id, { lat: s.lat, lon: s.lon }]))) });
  await pushToUser(redis, e.courier_id, { type: 'offer_confirmed', delivery_id: won.d.delivery_id, restaurant: r, stops, pickup_eta_s: won.eta });
  for (const x of others) await pushToUser(redis, x, { type: 'offer_withdrawn', delivery_id: e.delivery_id, reason: 'taken' });
  await trace(won.d.trace_id, 'dispatch.matched', { delivery_id: won.d.delivery_id, courier_id: e.courier_id, orders: won.orders.length, eta_s: won.eta });
}

// Safety net: a dispatcher that died mid-match leaves deliveries in MATCHING without a live owner.
setInterval(async () => {
  try {
    const { rows } = await pool.query(
      `UPDATE deliveries SET updated_at = now() WHERE delivery_id IN (
         SELECT delivery_id FROM deliveries WHERE status = 'MATCHING' AND updated_at < now() - interval '30 seconds' LIMIT 20 FOR UPDATE SKIP LOCKED)
       RETURNING delivery_id, trace_id`);
    for (const x of rows) if (!live.has(x.delivery_id)) await onRequested({ delivery_id: x.delivery_id, rematch: true }, x.trace_id);
  } catch (err) { onErr(err); }
}, 5000).unref();
setInterval(() => log('[dispatch]', JSON.stringify({ ...stats, in_flight: live.size })), 30_000).unref();

const consumer = kafka.consumer({ groupId: 'dispatchers', sessionTimeout: 15_000, heartbeatInterval: 3000 });
await retry('kafka', () => consumer.connect());
await consumer.subscribe({ topic: config.topics.dispatch });
consumer.on(consumer.events.GROUP_JOIN, (e) => log(`[dispatch] owns ${JSON.stringify(e.payload.memberAssignment)}`));
await consumer.run({
  eachMessage: async ({ message }) => {
    const e = JSON.parse(message.value.toString());
    const traceId = message.headers?.trace_id?.toString();
    try {
      if (e.type === 'DELIVERY_REQUESTED') await onRequested(e, traceId);
      else if (e.type === 'OFFER_RESPONSE') await onResponse(e);
    } catch (err) { onErr(err); }
  },
});
log('[dispatch] consuming', config.topics.dispatch, `(zone = H3 res ${config.h3.zoneRes}; cells res ${config.h3.cellRes}, rings ${D.rings})`);
