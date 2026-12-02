// Location sinks (consumer group; scale by adding instances, Kafka splits the courier partitions).
//
//   courier-locations --> 1. glitch filter      implied speed > 150 km/h from the last fix -> drop
//                         2. SNAP-TO-ROAD       project the fix onto the nearest road segment that agrees
//                                               with the heading (GPS drift puts couriers inside buildings
//                                               or on the wrong side of the street)
//                         3. REAL-TIME SINK     Redis: courier:{id} hash, GEO set, H3 res-8 cell sets
//                                               (dispatch reads these), live tracking to the order's
//                                               consumer via track:{order} with a road-network ETA
//                         4. ANALYTICS SINK     ClickHouse courier_pings, batched (raw + snapped + drift)
import { latLngToCell } from 'h3-js';
import { clickhouse, createPg, createRedis, kafka, loadGraph, retry } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { bearing, haversine } from '../shared/geo.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const redis = createRedis();
const graph = await loadGraph(pool);
await pool.end();
const stats = { pings: 0, glitches: 0, snapped: 0, ch_rows: 0 };
const etaCache = new Map(); // courier -> {at, etaToRestaurant, eta per drop}

function snap(lat, lon, heading) {
  const m = graph.matchEdge(lat, lon, heading, config.location.snapMaxM) ?? graph.matchEdge(lat, lon, null, config.location.snapMaxM);
  if (!m) return { lat, lon, drift: 0, road: '' };
  const e = graph.edges[m.edge]; const a = graph.nodes[e.from]; const b = graph.nodes[e.to];
  const p = { lat: a.lat + (b.lat - a.lat) * m.t, lon: a.lon + (b.lon - a.lon) * m.t };
  return { ...p, drift: haversine(lat, lon, p.lat, p.lon), road: e.name };
}
function etaSeconds(from, to) {
  const s = graph.nearestNode(from.lat, from.lon); const d = graph.nearestNode(to.lat, to.lon);
  if (!s || !d) return null;
  if (s.index === d.index) return 30;
  const r = graph.route(s.index, d.index, { mode: 'fastest' });
  return r ? Math.round(r.cost * 1.2) : null; // x1.2: two-wheeler in city traffic vs. free-flow limits
}

// ---------------------------------------------------------------- analytics sink (ClickHouse, batched)
let chRows = [];
setInterval(async () => {
  if (!chRows.length) return;
  const rows = chRows;
  chRows = [];
  try {
    await clickhouse('INSERT INTO courier_pings FORMAT JSONEachRow', rows);
    stats.ch_rows += rows.length;
  } catch (err) {
    console.error('[location-sink] clickhouse batch failed, re-queued:', err.message);
    chRows = rows.concat(chRows).slice(-50_000);
  }
}, 1000).unref();
setInterval(() => console.log('[location-sink]', JSON.stringify(stats)), 30_000).unref();

async function onPing(p) {
  stats.pings++;
  const key = `courier:${p.courier_id}`;
  const prev = await redis.hgetall(key);
  let heading = p.heading;
  if (prev.raw_lat) {
    const dt = (p.ts - Number(prev.ts)) / 1000;
    const dist = haversine(Number(prev.raw_lat), Number(prev.raw_lon), p.lat, p.lon);
    if (dt > 0 && dist > 50 && (dist / dt) * 3.6 > config.location.maxJumpKmh) { stats.glitches++; return; }
    if (heading == null && dist > 5) heading = bearing(Number(prev.raw_lat), Number(prev.raw_lon), p.lat, p.lon);
  }
  const s = snap(p.lat, p.lon, heading);
  if (s.drift > 10) stats.snapped++;
  const cell = latLngToCell(s.lat, s.lon, config.h3.cellRes);
  const m = redis.multi()
    .hset(key, { lat: s.lat, lon: s.lon, raw_lat: p.lat, raw_lon: p.lon, drift_m: s.drift.toFixed(1), road: s.road, ts: p.ts, cell })
    .expire(key, 86_400);
  if (prev.status && prev.status !== 'OFFLINE') {
    m.geoadd(`couriers:${config.city}`, s.lon, s.lat, p.courier_id).sadd(`cell:${cell}`, p.courier_id);
    if (prev.cell && prev.cell !== cell) m.srem(`cell:${prev.cell}`, p.courier_id);
  }
  await m.exec();

  // Live tracking for the consumers whose food this courier carries.
  if (prev.delivery_id && prev.orders) {
    const now = Date.now();
    let eta = etaCache.get(p.courier_id);
    if (!eta || now - eta.at > 5000 || eta.delivery !== prev.delivery_id) {
      const drops = JSON.parse(prev.drops ?? '{}');
      const toRestaurant = prev.phase === 'TO_RESTAURANT' ? etaSeconds(s, { lat: Number(prev.r_lat), lon: Number(prev.r_lon) }) : 0;
      const from = prev.phase === 'TO_RESTAURANT' ? { lat: Number(prev.r_lat), lon: Number(prev.r_lon) } : s;
      const per = {};
      for (const [oid, d] of Object.entries(drops)) per[oid] = (toRestaurant ?? 0) + (etaSeconds(from, d) ?? 0);
      eta = { at: now, delivery: prev.delivery_id, per };
      etaCache.set(p.courier_id, eta);
    }
    for (const oid of prev.orders.split(',')) {
      await redis.publish(`track:${oid}`, JSON.stringify({ type: 'courier_location', order_id: oid, lat: s.lat, lon: s.lon, phase: prev.phase, eta_s: eta.per[oid] ?? null, ts: p.ts }));
    }
  }
  chRows.push({ courier_id: p.courier_id, ts: new Date(p.ts).toISOString().replace('T', ' ').replace('Z', ''), lat: p.lat, lon: p.lon,
    snapped_lat: s.lat, snapped_lon: s.lon, drift_m: Number(s.drift.toFixed(1)), road: s.road, delivery_id: prev.delivery_id ?? '', speed_kmh: 0 });
}

const consumer = kafka.consumer({ groupId: 'location-sink', sessionTimeout: 15_000 });
await retry('kafka', () => consumer.connect());
await consumer.subscribe({ topic: config.topics.locations });
await consumer.run({
  partitionsConsumedConcurrently: 3,
  eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
    for (const msg of batch.messages) {   // in order per courier (key = courier_id -> same partition)
      try { await onPing(JSON.parse(msg.value.toString())); } catch (err) { console.error('[location-sink]', err.message); }
      resolveOffset(msg.offset);
    }
    await heartbeat();
  },
});
console.log('[location-sink] consuming', config.topics.locations);
