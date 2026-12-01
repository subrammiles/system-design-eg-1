// WebSocket handler (run N of them behind the load balancer). Holds live sockets only.
//
// Driver -> {type:'ping', lat, lon}               every ~3 s
//   1. glitch filter (implied speed > 200 km/h from the last fix -> drop)
//   2. HOT path:  Redis GEOADD geo:{region} + driver:{id} hash      (matching reads this, < 1 ms)
//   3. WARM path: Kafka driver-locations (batched, fire-and-forget) -> Cassandra history, analytics
//   4. on a trip: accumulate driven distance (billing) + push to the rider tracking it
//   5. "nearby cars": publish to the driver's geohash cell channel, throttled to 1 per 2 s
// Driver -> {type:'offer_response', ride_id, accept}   -> Kafka dispatch-events keyed by the ride's
//                                                         cell = the same dispatcher that sent the offer
// Rider  -> {type:'watch_nearby', lat, lon}       subscribe to the 9 cells around the rider
//        -> {type:'track', ride_id}               live position of my driver
// Server -> anything pushed to this handler's channel gw:{id} for one of its users
import http from 'node:http';
import { WebSocketServer } from 'ws';
import { verifyToken } from '../shared/auth.js';
import { config } from '../shared/config.js';
import { createPg, createProducer, createRedis, retry, tracer } from '../shared/clients.js';
import { geohashEncode, geohashNeighbors, haversine } from '../shared/geo.js';

const GW = config.gatewayId;
const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');
const producer = await createProducer();
const trace = tracer(redis, `ws-gateway(${GW})`);
const sockets = new Map();            // user id -> ws
const channelRefs = new Map();        // pub/sub channel -> Set<ws>
const stats = { pings: 0, dropped_glitch: 0, fanout: 0, kafka_batches: 0 };
const geoKey = `geo:${config.region}`;

// ---------------------------------------------------------------- Kafka warm path (batched)
let batch = [];
setInterval(async () => {
  if (!batch.length) return;
  const messages = batch;
  batch = [];
  try {
    await producer.raw.send({ topic: config.topics.driverLocations, messages });
    stats.kafka_batches++;
  } catch (err) {
    console.error('[ws] kafka location batch dropped:', err.message); // warm path is best effort; Redis already has the latest fix
  }
}, 250).unref();

// ---------------------------------------------------------------- channel subscriptions (ref-counted)
function subscribe(ws, channel) {
  if (!channelRefs.has(channel)) {
    channelRefs.set(channel, new Set());
    sub.subscribe(channel).catch(() => {});
  }
  channelRefs.get(channel).add(ws);
  ws.channels.add(channel);
}
function unsubscribeAll(ws) {
  for (const ch of ws.channels) {
    const set = channelRefs.get(ch);
    set?.delete(ws);
    if (set && !set.size) {
      channelRefs.delete(ch);
      sub.unsubscribe(ch).catch(() => {});
    }
  }
  ws.channels.clear();
}
await sub.subscribe(`gw:${GW}`);
sub.on('message', (channel, raw) => {
  if (channel === `gw:${GW}`) {
    const { user_id: userId, message } = JSON.parse(raw);
    const ws = sockets.get(userId);
    if (ws?.readyState === ws.OPEN) ws.send(JSON.stringify(message));
    return;
  }
  for (const ws of channelRefs.get(channel) ?? []) if (ws.readyState === ws.OPEN) ws.send(raw);
});

// ---------------------------------------------------------------- driver location pipeline
async function onPing(ws, m) {
  const lat = Number(m.lat);
  const lon = Number(m.lon);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return;
  const ts = Date.now();
  stats.pings++;
  const key = `driver:${ws.userId}`;
  const d = await redis.hgetall(key);
  if (d.lat) {
    const dt = (ts - Number(d.ts)) / 1000;
    const dist = haversine(Number(d.lat), Number(d.lon), lat, lon);
    if (dt > 0 && (dist / dt) * 3.6 > config.location.maxJumpKmh && dist > 50) {
      stats.dropped_glitch++;
      return;
    }
    if (d.ride_id && d.phase === 'IN_PROGRESS' && dist < 2000) await redis.incrbyfloat(`ride:${d.ride_id}:dist`, dist);
  }
  const cell = geohashEncode(lat, lon, 6);
  await redis.multi()
    .geoadd(geoKey, lon, lat, ws.userId)
    .hset(key, { lat, lon, ts, cell, gw: GW })
    .expire(key, 3600)
    .exec();
  if (d.ride_id) {
    await redis.publish(`track:${d.ride_id}`, JSON.stringify({ type: 'driver_location', ride_id: d.ride_id, lat, lon, ts }));
  } else if (d.status === 'AVAILABLE' && ts - (ws.lastFanout ?? 0) >= config.location.fanoutThrottleMs) {
    ws.lastFanout = ts;
    stats.fanout++;
    await redis.publish(`cell:${cell}`, JSON.stringify({ type: 'nearby_car', driver_id: ws.userId, lat, lon, vehicle_type: d.vehicle_type }));
  }
  batch.push({ key: ws.userId, value: JSON.stringify({ driver_id: ws.userId, lat, lon, ts, status: d.status ?? 'UNKNOWN', ride_id: d.ride_id || null, phase: d.phase || null, cell }) });
}

async function onOfferResponse(ws, m) {
  const cell = await redis.get(`ride:${m.ride_id}:cell`);
  if (!cell) return ws.send(JSON.stringify({ type: 'error', error: 'unknown ride' }));
  await producer.send(config.topics.dispatch, cell, { type: 'OFFER_RESPONSE', ride_id: m.ride_id, driver_id: ws.userId, accept: Boolean(m.accept), at: Date.now() }, m.trace_id);
  await trace(m.trace_id, m.accept ? 'offer.accepted_by_driver' : 'offer.rejected_by_driver', { ride_id: m.ride_id, driver_id: ws.userId });
  return undefined;
}

async function onTrack(ws, m) {
  const r = (await pool.query('SELECT rider_id FROM rides WHERE ride_id = $1', [m.ride_id])).rows[0];
  if (r?.rider_id !== ws.userId) return ws.send(JSON.stringify({ type: 'error', error: 'not your ride' }));
  subscribe(ws, `track:${m.ride_id}`);
  return ws.send(JSON.stringify({ type: 'tracking', ride_id: m.ride_id }));
}

function onWatchNearby(ws, m) {
  // Spatial partitioning of the fan-out: a rider only hears cars in the 9 cells around them.
  for (const ch of [...ws.channels].filter((c) => c.startsWith('cell:'))) {
    channelRefs.get(ch)?.delete(ws);
    ws.channels.delete(ch);
  }
  const c = geohashEncode(Number(m.lat), Number(m.lon), 6);
  for (const cell of [c, ...geohashNeighbors(c)]) subscribe(ws, `cell:${cell}`);
  ws.send(JSON.stringify({ type: 'watching', cells: 9 }));
}

// ---------------------------------------------------------------- server
const server = http.createServer((req, res) => {
  res.writeHead(req.url === '/health' ? 200 : 404, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ gateway: GW, connections: sockets.size, channels: channelRefs.size, stats }));
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });

wss.on('connection', async (ws, req) => {
  const userId = verifyToken(new URL(req.url, 'http://x').searchParams.get('token'), config.authSecret);
  const user = userId && (await pool.query('SELECT role FROM users WHERE user_id = $1', [userId])).rows[0];
  if (!user) return ws.close(4001, 'unauthorized');
  Object.assign(ws, { userId, role: user.role, channels: new Set(), isAlive: true });
  sockets.get(userId)?.close(4000, 'replaced');
  sockets.set(userId, ws);
  await redis.multi().set(`ws:user:${userId}`, GW, 'EX', 90).sadd(`ws:gw:${GW}`, userId).exec();
  ws.send(JSON.stringify({ type: 'hello', gateway: GW, role: user.role }));

  ws.on('pong', () => {
    ws.isAlive = true;
    redis.set(`ws:user:${userId}`, GW, 'EX', 90).catch(() => {});
  });
  ws.on('message', async (raw) => {
    try {
      const m = JSON.parse(raw);
      if (ws.role === 'DRIVER' && m.type === 'ping') return await onPing(ws, m);
      if (ws.role === 'DRIVER' && m.type === 'offer_response') return await onOfferResponse(ws, m);
      if (ws.role === 'RIDER' && m.type === 'track') return await onTrack(ws, m);
      if (ws.role === 'RIDER' && m.type === 'watch_nearby') return onWatchNearby(ws, m);
      return ws.send(JSON.stringify({ type: 'error', error: `unsupported message ${m.type} for ${ws.role}` }));
    } catch (err) {
      return ws.send(JSON.stringify({ type: 'error', error: err.message }));
    }
  });
  ws.on('close', async () => {
    unsubscribeAll(ws);
    if (sockets.get(userId) === ws) {
      sockets.delete(userId);
      // remove only if still mapped to this handler (the user may have reconnected elsewhere)
      await redis.eval("if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('DEL', KEYS[1]) end return redis.call('SREM', KEYS[2], ARGV[2])",
        2, `ws:user:${userId}`, `ws:gw:${GW}`, GW, userId).catch(() => {});
    }
  });
  return undefined;
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) ws.terminate();
    else { ws.isAlive = false; ws.ping(); }
  }
}, 25_000).unref();

server.listen(config.port, () => console.log(`[ws-gateway ${GW}] :${config.port}`));
