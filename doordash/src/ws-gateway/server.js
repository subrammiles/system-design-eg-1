// WebSocket gateway (run N behind the edge LB) = the "Location Ingestor" + realtime push.
//
// Courier  -> {type:'ping', lat, lon, heading?}   batched into Kafka courier-locations every 100 ms.
//             Nothing else on the write path: 1M couriers x 1 ping / 3 s = 333k msg/s is absorbed by
//             Kafka; the sinks (Redis real-time, ClickHouse analytics) consume at their own pace.
// Courier  -> {type:'offer_response', delivery_id, accept}  -> Kafka dispatch-events keyed by the
//             delivery's zone = the dispatcher that sent the offer.
// Consumer -> {type:'track', order_id}             subscribe to the courier's live position.
// Server   -> anything pushed to gw:{id} for a user connected here (status updates, offers, receipts).
import http from 'node:http';
import { WebSocketServer } from 'ws';
import { verifyToken } from '../shared/auth.js';
import { createPg, createProducer, createRedis, retry, tracer } from '../shared/clients.js';
import { config } from '../shared/config.js';

const GW = config.gatewayId;
const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');
const producer = await createProducer();
const trace = tracer(redis, `ws-gateway(${GW})`);
const sockets = new Map();       // user_id -> ws
const channelRefs = new Map();   // channel -> Set<ws>
const stats = { pings: 0, rejected: 0, kafka_batches: 0 };

let batch = [];
setInterval(async () => {
  if (!batch.length) return;
  const messages = batch;
  batch = [];
  try {
    await producer.raw.send({ topic: config.topics.locations, messages, acks: 1 });
    stats.kafka_batches++;
  } catch (err) {
    console.error('[ws] location batch dropped:', err.message); // best effort: the next ping supersedes it
  }
}, 100).unref();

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
    if (set && !set.size) { channelRefs.delete(ch); sub.unsubscribe(ch).catch(() => {}); }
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

async function onMessage(ws, m) {
  if (ws.role === 'COURIER' && m.type === 'ping') {
    const lat = Number(m.lat); const lon = Number(m.lon);
    if (!Number.isFinite(lat) || !Number.isFinite(lon) || Math.abs(lat) > 90 || Math.abs(lon) > 180) { stats.rejected++; return; }
    stats.pings++;
    batch.push({ key: ws.userId, value: JSON.stringify({ courier_id: ws.userId, lat, lon, heading: m.heading ?? null, ts: Date.now() }) });
    return;
  }
  if (ws.role === 'COURIER' && m.type === 'offer_response') {
    const zone = await redis.get(`delivery:${m.delivery_id}:zone`);
    if (!zone) { ws.send(JSON.stringify({ type: 'error', error: 'unknown delivery' })); return; }
    await producer.send(config.topics.dispatch, zone, { type: 'OFFER_RESPONSE', delivery_id: m.delivery_id, courier_id: ws.userId, accept: Boolean(m.accept), at: Date.now() }, m.trace_id);
    await trace(m.trace_id, m.accept ? 'offer.accepted' : 'offer.rejected', { delivery_id: m.delivery_id, courier_id: ws.userId });
    return;
  }
  if (ws.role === 'CONSUMER' && m.type === 'track') {
    const o = (await pool.query('SELECT consumer_id FROM orders WHERE order_id = $1', [m.order_id])).rows[0];
    if (o?.consumer_id !== ws.userId) { ws.send(JSON.stringify({ type: 'error', error: 'not your order' })); return; }
    subscribe(ws, `track:${m.order_id}`);
    ws.send(JSON.stringify({ type: 'tracking', order_id: m.order_id }));
    return;
  }
  ws.send(JSON.stringify({ type: 'error', error: `unsupported ${m.type} for ${ws.role}` }));
}

const server = http.createServer((req, res) => {
  res.writeHead(req.url === '/health' ? 200 : 404, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ gateway: GW, connections: sockets.size, stats }));
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
wss.on('connection', async (ws, req) => {
  const userId = verifyToken(new URL(req.url, 'http://x').searchParams.get('token'), config.authSecret);
  const user = userId && (await pool.query('SELECT role FROM users WHERE user_id = $1', [userId])).rows[0];
  if (!user) return ws.close(4001, 'unauthorized');
  Object.assign(ws, { userId, role: user.role, channels: new Set(), isAlive: true });
  sockets.get(userId)?.close(4000, 'replaced');
  sockets.set(userId, ws);
  await redis.set(`ws:user:${userId}`, GW, 'EX', 90);
  ws.send(JSON.stringify({ type: 'hello', gateway: GW, role: user.role }));
  ws.on('pong', () => { ws.isAlive = true; redis.set(`ws:user:${userId}`, GW, 'EX', 90).catch(() => {}); });
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    onMessage(ws, m).catch((err) => ws.send(JSON.stringify({ type: 'error', error: err.message })));
  });
  ws.on('close', async () => {
    unsubscribeAll(ws);
    if (sockets.get(userId) === ws) {
      sockets.delete(userId);
      await redis.eval("if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0", 1, `ws:user:${userId}`, GW).catch(() => {});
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
