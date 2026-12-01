// Dispatch (DISCO): match ride requests with drivers.
//
// Sharding: dispatch-events is keyed by the pickup cell (geohash-5), and dispatchers form a Kafka
// consumer group. Kafka gives each partition - i.e. a set of cells - to exactly ONE dispatcher and
// rebalances when one joins or dies (Uber did this with ringpop: consistent hashing + gossip).
// A ride's request AND every driver's response to its offers land on the same partition, so the
// owning dispatcher sees the whole conversation in order, with no cross-node coordination.
//
// Per request:
//   1. expanding search    Redis GEOSEARCH 1 km -> 3 km -> 5 km until enough candidates
//   2. filter              AVAILABLE, fresh ping (< 30 s), vehicle type, rating >= 4.0, not already asked
//   3. ETA                 road-network A* for the 10 straight-line nearest (not crow-flies distance)
//   4. rank                score = ETA (60%) + rating + acceptance rate + idle time (fairness)
//   5. batched offer       top 3 drivers at once, 10 s to answer
//   6. first accept wins   one transaction: ride DISPATCHING->ACCEPTED and driver AVAILABLE->ON_TRIP,
//                          both conditional; other offers withdrawn. Late accepts get "offer closed".
//   7. no takers           next round (excluding those asked) ... then NO_DRIVERS
import { config } from '../shared/config.js';
import { createPg, createProducer, createRedis, kafka, loadGraph, retry, tracer, withTx } from '../shared/clients.js';
import { haversine } from '../shared/geo.js';
import { pushToUser } from '../shared/push.js';
import { driverScore, sealDigest } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const redis = createRedis();
const graph = await loadGraph(pool);
const producer = await createProducer();
const trace = tracer(redis, `dispatch(${process.env.HOSTNAME ?? process.pid})`);
const D = config.dispatch;
const live = new Map(); // ride_id -> {round, offered:Set, excluded:Set, timer, traceId}
const stats = { requests: 0, matched: 0, no_drivers: 0, offers: 0, late_accepts: 0 };

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function etaSeconds(from, to) {
  const a = graph.nearestNode(from.lat, from.lon);
  const b = graph.nearestNode(to.lat, to.lon);
  if (!a || !b) return Infinity;
  if (a.index === b.index) return 30;
  const r = graph.route(a.index, b.index, { mode: 'fastest' });
  return r ? Math.round(r.cost) : Infinity;
}

async function candidates(ride, excluded) {
  for (const radius of D.radiiMeters) {
    const hits = await redis.geosearch(`geo:${config.region}`, 'FROMLONLAT', ride.pickup_lon, ride.pickup_lat, 'BYRADIUS', radius, 'm', 'ASC', 'COUNT', 50, 'WITHDIST');
    const ids = hits.map(([id]) => id).filter((id) => !excluded.has(id));
    const pipe = redis.pipeline();
    for (const id of ids) pipe.hgetall(`driver:${id}`);
    const states = (await pipe.exec()).map(([, v]) => v);
    const now = Date.now();
    const eligible = ids.map((id, i) => ({ id, ...states[i] })).filter((d) => d.status === 'AVAILABLE'
      && now - Number(d.ts ?? 0) < config.location.staleSeconds * 1000
      && d.vehicle_type === ride.vehicle_type
      && Number(d.rating ?? 5) >= D.minRating);
    if (eligible.length >= D.batchSize || radius === D.radiiMeters.at(-1)) return { radius, eligible };
  }
  return { radius: 0, eligible: [] };
}

async function runRound(rideId) {
  const st = live.get(rideId);
  if (!st) return;
  const ride = (await pool.query('SELECT * FROM rides WHERE ride_id = $1', [rideId])).rows[0];
  if (!ride || ride.status !== 'DISPATCHING') return finish(rideId);
  st.round++;
  if (st.round > D.maxRounds) {
    const r = await pool.query(`UPDATE rides SET status = 'NO_DRIVERS', updated_at = now() WHERE ride_id = $1 AND status = 'DISPATCHING' RETURNING rider_id`, [rideId]);
    if (r.rowCount) {
      stats.no_drivers++;
      await pushToUser(redis, r.rows[0].rider_id, { type: 'no_drivers', ride_id: rideId, text: 'No drivers available right now' });
      await producer.send(config.topics.trips, rideId, { type: 'RIDE_NO_DRIVERS', ride_id: rideId, cell: ride.pickup_cell, at: Date.now() }, st.traceId);
      await trace(st.traceId, 'dispatch.no_drivers', { ride_id: rideId, rounds: st.round - 1 });
    }
    return finish(rideId);
  }
  await pool.query('UPDATE rides SET dispatch_round = $2, updated_at = now() WHERE ride_id = $1', [rideId, st.round]);

  const pickup = { lat: ride.pickup_lat, lon: ride.pickup_lon };
  const { radius, eligible } = await candidates(ride, st.excluded);
  if (!eligible.length) {
    await trace(st.traceId, 'dispatch.no_candidates', { ride_id: rideId, round: st.round });
    st.timer = setTimeout(() => runRound(rideId).catch(onErr), 3000); // supply may free up: retry soon
    return undefined;
  }
  // Road-network ETA only for the closest few (A* per candidate is the expensive part).
  const nearest = eligible.map((d) => ({ ...d, straight: haversine(Number(d.lat), Number(d.lon), pickup.lat, pickup.lon) }))
    .sort((a, b) => a.straight - b.straight).slice(0, D.etaCandidates);
  const ranked = nearest.map((d) => {
    const eta = etaSeconds({ lat: Number(d.lat), lon: Number(d.lon) }, pickup);
    return { ...d, eta, score: driverScore({ etaS: eta, rating: Number(d.rating ?? 5), acceptanceRate: Number(d.acceptance ?? 1), idleS: (Date.now() - Number(d.idle_since ?? Date.now())) / 1000 }) };
  }).filter((d) => Number.isFinite(d.eta)).sort((a, b) => b.score - a.score);
  const batch = ranked.slice(0, D.batchSize);

  await withTx(pool, async (c) => {
    for (const d of batch) {
      await c.query(`INSERT INTO ride_offers (ride_id, driver_id, round, eta_s, score, status) VALUES ($1, $2, $3, $4, $5, 'OFFERED')
                     ON CONFLICT (ride_id, driver_id) DO UPDATE SET round = EXCLUDED.round, status = 'OFFERED', eta_s = EXCLUDED.eta_s`,
      [rideId, d.id, st.round, d.eta, d.score]);
      await c.query('UPDATE drivers SET offers_received = offers_received + 1 WHERE driver_id = $1', [d.id]);
    }
  });
  for (const d of batch) {
    st.offered.add(d.id);
    st.excluded.add(d.id);
    stats.offers++;
    await pushToUser(redis, d.id, {
      type: 'ride_offer', ride_id: rideId, pickup, drop: { lat: ride.drop_lat, lon: ride.drop_lon }, fare: ride.quoted_fare,
      pickup_eta_s: d.eta, expires_in_ms: D.offerTimeoutMs, trace_id: st.traceId,
    });
  }
  await trace(st.traceId, 'dispatch.offered', { ride_id: rideId, round: st.round, radius_m: radius, candidates: eligible.length,
    offered: batch.map((d) => ({ driver: d.id, eta_s: d.eta, score: d.score })) });
  st.timer = setTimeout(() => expireRound(rideId).catch(onErr), D.offerTimeoutMs);
  return undefined;
}

async function expireRound(rideId) {
  const st = live.get(rideId);
  if (!st) return;
  await pool.query(`UPDATE ride_offers SET status = 'EXPIRED' WHERE ride_id = $1 AND status = 'OFFERED'`, [rideId]);
  for (const id of st.offered) await pushToUser(redis, id, { type: 'offer_withdrawn', ride_id: rideId, reason: 'timeout' });
  st.offered.clear();
  await runRound(rideId);
}

function finish(rideId) {
  const st = live.get(rideId);
  if (st) clearTimeout(st.timer);
  live.delete(rideId);
}

async function onRequested(e, traceId) {
  stats.requests++;
  if (live.has(e.ride_id)) return;
  const ride = (await pool.query('SELECT status, trace_id FROM rides WHERE ride_id = $1', [e.ride_id])).rows[0];
  if (ride?.status !== 'DISPATCHING') return;
  // A re-match keeps excluding drivers already asked (e.g. the one who cancelled).
  const asked = (await pool.query(`SELECT driver_id FROM ride_offers WHERE ride_id = $1`, [e.ride_id])).rows.map((r) => r.driver_id);
  live.set(e.ride_id, { round: 0, offered: new Set(), excluded: new Set(asked), timer: null, traceId: traceId ?? ride.trace_id });
  await trace(traceId ?? ride.trace_id, e.rematch ? 'dispatch.rematch' : 'dispatch.received', { ride_id: e.ride_id });
  await runRound(e.ride_id);
}

async function onResponse(e) {
  const st = live.get(e.ride_id);
  if (!e.accept) {
    await pool.query(`UPDATE ride_offers SET status = 'REJECTED' WHERE ride_id = $1 AND driver_id = $2 AND status = 'OFFERED'`, [e.ride_id, e.driver_id]);
    if (st) {
      st.offered.delete(e.driver_id);
      if (!st.offered.size) { clearTimeout(st.timer); await runRound(e.ride_id); } // everyone said no: next round now
    }
    return;
  }
  // FIRST ACCEPT WINS - enforced by the database, not by this process's memory.
  const won = await withTx(pool, async (c) => {
    const offer = (await c.query(`SELECT * FROM ride_offers WHERE ride_id = $1 AND driver_id = $2 AND status = 'OFFERED' FOR UPDATE`, [e.ride_id, e.driver_id])).rows[0];
    if (!offer) return null;
    const drv = await c.query(`UPDATE drivers SET status = 'ON_TRIP', offers_accepted = offers_accepted + 1, version = version + 1
                                WHERE driver_id = $1 AND status = 'AVAILABLE' RETURNING driver_id`, [e.driver_id]);
    if (!drv.rowCount) return null; // driver got another ride meanwhile
    const ride = (await c.query(
      `UPDATE rides SET status = 'ACCEPTED', driver_id = $2, pickup_eta_s = $3, accepted_at = now(), updated_at = now(), version = version + 1
        WHERE ride_id = $1 AND status = 'DISPATCHING' RETURNING *`, [e.ride_id, e.driver_id, offer.eta_s])).rows[0];
    if (!ride) throw Object.assign(new Error('ride no longer dispatching'), { lost: true }); // rolls back the driver update too
    await c.query(`UPDATE ride_offers SET status = CASE WHEN driver_id = $2 THEN 'ACCEPTED' ELSE 'WITHDRAWN' END WHERE ride_id = $1 AND status = 'OFFERED'`, [e.ride_id, e.driver_id]);
    await c.query('INSERT INTO outbox (topic, key, payload, trace_id) VALUES ($1, $2, $3, $4)',
      [config.topics.trips, e.ride_id, { type: 'RIDE_ACCEPTED', ride_id: e.ride_id, rider_id: ride.rider_id, driver_id: e.driver_id, eta_s: offer.eta_s, at: Date.now() }, ride.trace_id]);
    return ride;
  }).catch((err) => {
    if (err.lost) return null;
    throw err;
  });

  if (!won) {
    stats.late_accepts++;
    await pushToUser(redis, e.driver_id, { type: 'offer_closed', ride_id: e.ride_id, text: 'This ride was taken by another driver' });
    return;
  }
  stats.matched++;
  const others = st ? [...st.offered].filter((id) => id !== e.driver_id) : [];
  finish(e.ride_id);
  await redis.hset(`driver:${e.driver_id}`, { status: 'ON_TRIP', ride_id: e.ride_id, phase: 'ACCEPTED' });
  const drv = (await pool.query('SELECT u.name, u.rating_avg, d.plate, d.vehicle_type FROM users u JOIN drivers d ON d.driver_id = u.user_id WHERE u.user_id = $1', [e.driver_id])).rows[0];
  await pushToUser(redis, won.rider_id, { type: 'driver_assigned', ride_id: e.ride_id, driver: { driver_id: e.driver_id, ...drv }, pickup_eta_s: won.pickup_eta_s });
  await pushToUser(redis, e.driver_id, {
    type: 'offer_confirmed', ride_id: e.ride_id, pickup: { lat: won.pickup_lat, lon: won.pickup_lon }, drop: { lat: won.drop_lat, lon: won.drop_lon },
    digest: sealDigest({ ride_id: won.ride_id, rider_id: won.rider_id, driver_id: e.driver_id, status: 'ACCEPTED', vehicle_type: won.vehicle_type,
      pickup: [won.pickup_lat, won.pickup_lon], drop: [won.drop_lat, won.drop_lon], pickup_cell: won.pickup_cell, quoted_fare: won.quoted_fare,
      surge: Number(won.surge), est_distance_m: won.est_distance_m, est_duration_s: won.est_duration_s }, config.digestKey),
  });
  for (const id of others) await pushToUser(redis, id, { type: 'offer_withdrawn', ride_id: e.ride_id, reason: 'taken' });
  await trace(won.trace_id, 'dispatch.matched', { ride_id: e.ride_id, driver_id: e.driver_id, eta_s: won.pickup_eta_s });
}

async function onCancelled(e) {
  const st = live.get(e.ride_id);
  if (!st) return;
  for (const id of st.offered) await pushToUser(redis, id, { type: 'offer_withdrawn', ride_id: e.ride_id, reason: 'rider cancelled' });
  await pool.query(`UPDATE ride_offers SET status = 'WITHDRAWN' WHERE ride_id = $1 AND status = 'OFFERED'`, [e.ride_id]);
  finish(e.ride_id);
}

const onErr = (err) => console.error('[dispatch]', err.message);

// Safety net: a dispatcher that died mid-match leaves rides in DISPATCHING. Whoever notices first
// claims them (conditional update) and restarts matching.
setInterval(async () => {
  try {
    const { rows } = await pool.query(
      `UPDATE rides SET updated_at = now() WHERE status = 'DISPATCHING' AND updated_at < now() - interval '25 seconds'
         AND ride_id = ANY(SELECT ride_id FROM rides WHERE status = 'DISPATCHING' AND updated_at < now() - interval '25 seconds' LIMIT 20 FOR UPDATE SKIP LOCKED)
       RETURNING ride_id, trace_id`);
    for (const r of rows) if (!live.has(r.ride_id)) await onRequested({ ride_id: r.ride_id, rematch: true }, r.trace_id);
  } catch (err) { onErr(err); }
}, 5000).unref();
setInterval(() => console.log('[dispatch]', JSON.stringify({ ...stats, in_flight: live.size })), 30_000).unref();

const consumer = kafka.consumer({ groupId: 'dispatchers', sessionTimeout: 15_000, heartbeatInterval: 3000 });
await retry('kafka', () => consumer.connect());
await consumer.subscribe({ topic: config.topics.dispatch });
consumer.on(consumer.events.GROUP_JOIN, (e) => console.log(`[dispatch] owns partitions ${JSON.stringify(e.payload.memberAssignment)}`));
await consumer.run({
  eachMessage: async ({ message }) => {
    const e = JSON.parse(message.value.toString());
    const traceId = message.headers?.trace_id?.toString();
    try {
      if (e.type === 'RIDE_REQUESTED') await onRequested(e, traceId);
      else if (e.type === 'OFFER_RESPONSE') await onResponse(e);
      else if (e.type === 'RIDE_CANCELLED') await onCancelled(e);
    } catch (err) {
      onErr(err);
      await sleep(200);
    }
  },
});
console.log('[dispatch] consuming', config.topics.dispatch);
