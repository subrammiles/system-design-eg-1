// Traffic stream processor:  GPS stream -> map matching -> speed per road segment -> Redis.
//
//   for each device, its fixes over the last ~5 s give a heading and a speed (distance / time)
//   map matching: the fix is snapped to the nearest road segment whose direction agrees with
//                 the heading (so the two carriageways of a road get separate speeds)
//   aggregation:  exponentially weighted moving average per segment (recent probes dominate)
//   output:       traffic:speed {edge_id: km/h}, traffic:ts {edge_id: last update} every 2 s;
//                 traffic:version bumps when anything changed (routing cache keys include it)
//
// In production this is a Kafka consumer group partitioned by device_id (all fixes of a device
// on one consumer, so per-device state stays local), e.g. Flink with windowed aggregates.
import { config } from '../shared/config.js';
import { createPg, createRedis, loadGraph, retry, sleep } from '../shared/clients.js';
import { bearing, haversine } from '../shared/geo.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const graph = await loadGraph(pool);
const redis = createRedis();
const reader = createRedis('redis-stream'); // blocking reads get their own connection
const devices = new Map(); // device -> recent fixes [{lat, lon, ts}]
const segments = new Map(); // edge_id -> {kmh, n, ts}
const dirty = new Set();
const stats = { pings: 0, matched: 0, unmatched: 0 };

// Speed and heading are measured over a ~5 s window of fixes, not between two consecutive ones:
// with ~4 m GPS noise and 1 s fixes, a single interval's speed is off by up to +-20 km/h, which
// makes a car crawling at 8 km/h look like 25 km/h. Over 5 s the error shrinks ~5x.
const WINDOW_MS = 5000;
function observe(device, lat, lon, ts) {
  stats.pings++;
  const hist = devices.get(device) ?? [];
  hist.push({ lat, lon, ts });
  while (hist.length > 2 && ts - hist[0].ts > WINDOW_MS) hist.shift();
  devices.set(device, hist);
  const first = hist[0];
  const dt = (ts - first.ts) / 1000;
  if (hist.length < 3 || dt < 2 || dt > 30) return;
  const d = haversine(first.lat, first.lon, lat, lon);
  const kmh = (d / dt) * 3.6;
  if (kmh > 150) return;
  // Heading over the window too; a (nearly) stationary vehicle has none: match by position only.
  const heading = d >= 8 ? bearing(first.lat, first.lon, lat, lon) : null;
  const m = graph.matchEdge(lat, lon, heading);
  if (!m) {
    stats.unmatched++;
    return;
  }
  stats.matched++;
  const s = segments.get(m.edge_id);
  const a = config.traffic.ewmaAlpha;
  segments.set(m.edge_id, s && ts - s.ts < config.routing.trafficMaxAgeMs
    ? { kmh: a * kmh + (1 - a) * s.kmh, n: s.n + 1, ts }
    : { kmh, n: 1, ts });
  dirty.add(m.edge_id);
}

async function flush() {
  for (;;) {
    await sleep(config.traffic.flushMs);
    try {
      if (!dirty.size) continue;
      const speed = []; const ts = [];
      for (const id of dirty) {
        const s = segments.get(id);
        speed.push(id, s.kmh.toFixed(1));
        ts.push(id, s.ts);
      }
      dirty.clear();
      await redis.multi().hset('traffic:speed', ...speed).hset('traffic:ts', ...ts).incr('traffic:version').exec();
    } catch (err) {
      console.error('[traffic] flush', err.message);
    }
  }
}

setInterval(() => console.log(`[traffic] pings=${stats.pings} matched=${stats.matched} unmatched=${stats.unmatched} segments=${segments.size}`), 30_000).unref();

async function consume() {
  try {
    await reader.xgroup('CREATE', 'gps', 'traffic', '$', 'MKSTREAM');
  } catch (err) {
    if (!String(err.message).includes('BUSYGROUP')) throw err;
  }
  for (;;) {
    try {
      const res = await reader.xreadgroup('GROUP', 'traffic', 'traffic-1', 'COUNT', 500, 'BLOCK', 2000, 'STREAMS', 'gps', '>');
      const entries = res?.[0]?.[1] ?? [];
      for (const [, f] of entries) {
        const o = {};
        for (let i = 0; i < f.length; i += 2) o[f[i]] = f[i + 1];
        observe(o.d, Number(o.lat), Number(o.lon), Number(o.ts));
      }
      if (entries.length) await reader.xack('gps', 'traffic', ...entries.map(([id]) => id));
    } catch (err) {
      console.error('[traffic] consume', err.message);
      await sleep(1000);
    }
  }
}

console.log(`[traffic] graph loaded: ${graph.nodes.length} nodes, ${graph.edges.length} segments`);
flush();
consume();
