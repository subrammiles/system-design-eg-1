// Marketplace simulator: the other two sides of the market, so the system runs under real load.
//
//   couriers     register, go online, ping GPS every 2 s (with a few metres of GPS noise) while
//                cruising the road graph; accept offers (85%); drive to the restaurant, wait for
//                READY, pick up, drive the stops, deliver. Time runs SIM_SPEEDUP x faster.
//   restaurants  tablets for the seeded restaurants: accept (95%) with a short prep time, mark
//                PREPARING, then READY when the promised time comes.
//   consumers    a few customers ordering from nearby seeded restaurants every so often.
// Everything goes through the public API / WebSocket gateway, like real apps. (The tablets find
// new orders by reading PostgreSQL directly - the simulator's one shortcut, instead of 240 sockets.)
import WebSocket from 'ws';
import { issueToken } from '../src/shared/auth.js';
import { config } from '../src/shared/config.js';
import { createPg, loadGraph, retry, sleep } from '../src/shared/clients.js';
import { CENTER } from '../src/shared/cityGen.js';
import { haversine, offset } from '../src/shared/geo.js';

const COURIERS = Number(process.env.SIM_COURIERS ?? 30);
const ORDERS_PER_MIN = Number(process.env.SIM_ORDERS_PER_MIN ?? 4);
const SPEEDUP = Number(process.env.SIM_SPEEDUP ?? 5);
const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM restaurants LIMIT 1'));
const graph = await loadGraph(pool);
await retry('api', () => fetch(`${config.apiUrl}/health`).then((r) => { if (!r.ok) throw new Error('api not ready'); }));
let seed = 99;
const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
const api = async (method, path, token, body) => {
  const r = await fetch(`${config.apiUrl}${path}`, { method, headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) }, body: body && JSON.stringify(body) });
  return { status: r.status, json: await r.json().catch(() => null) };
};
const centralNode = (km) => { for (;;) { const i = Math.floor(rand() * graph.nodes.length); if (haversine(graph.nodes[i].lat, graph.nodes[i].lon, CENTER.lat, CENTER.lon) < km * 1000) return i; } };
const path = (a, b) => (a === b ? [] : graph.route(a, b, { mode: 'fastest' })?.edges ?? []);

// ================================================================ couriers
class Courier {
  constructor(i) {
    Object.assign(this, { i, node: centralNode(3), path: [], k: 0, pos: 0, state: 'IDLE', job: null });
    this.vehicle = i % 6 === 0 ? 'CAR' : i % 2 ? 'SCOOTER' : 'BIKE';
  }
  get position() {
    if (!this.path.length) return graph.nodes[this.node];
    const e = graph.edges[this.path[this.k]]; const a = graph.nodes[e.from]; const b = graph.nodes[e.to]; const t = this.pos / e.length_m;
    return { lat: a.lat + (b.lat - a.lat) * t, lon: a.lon + (b.lon - a.lon) * t };
  }
  currentNode() { return this.path.length ? graph.edges[this.path[this.k]].from : this.node; }
  goTo(target) { this.path = path(this.currentNode(), target); this.k = 0; this.pos = 0; if (!this.path.length) this.node = target; }
  async start() {
    const u = (await api('POST', '/users', null, { name: `Courier ${this.i}`, role: 'COURIER', vehicle: this.vehicle })).json;
    Object.assign(this, { id: u.user_id, token: u.token });
    await api('POST', '/couriers/me/online', this.token, this.position);
    this.connect();
    this.goTo(centralNode(3));
    setInterval(() => this.tick(2).catch((e) => console.error(`[sim courier ${this.i}]`, e.message)), 2000);
  }
  connect() {
    this.ws = new WebSocket(`${config.wsUrl}?token=${encodeURIComponent(this.token)}`);
    this.ws.on('message', (raw) => this.onMessage(JSON.parse(raw)).catch(() => {}));
    this.ws.on('close', () => setTimeout(() => this.connect(), 1000 + rand() * 2000));
    this.ws.on('error', () => {});
  }
  send(m) { if (this.ws?.readyState === WebSocket.OPEN) this.ws.send(JSON.stringify(m)); }
  async onMessage(m) {
    if (m.type === 'delivery_offer' && this.state === 'IDLE') {
      await sleep(500 + rand() * 1000);
      this.send({ type: 'offer_response', delivery_id: m.delivery_id, accept: rand() < 0.85, trace_id: m.trace_id });
    } else if (m.type === 'offer_confirmed') {
      this.state = 'TO_RESTAURANT';
      this.job = m;
      this.goTo(graph.nearestNode(m.restaurant.lat, m.restaurant.lon).index);
    } else if (m.type === 'delivery_changed' && !m.remaining.length) {
      this.state = 'IDLE'; this.job = null; this.goTo(centralNode(3));
    }
  }
  async tick(dt) {
    let left = dt * SPEEDUP;
    while (left > 0 && this.path.length) {
      const e = graph.edges[this.path[this.k]];
      const v = Math.min(e.speed_kmh, 35) / 3.6;
      const need = (e.length_m - this.pos) / v;
      if (need > left) { this.pos += v * left; break; }
      left -= need; this.k++; this.pos = 0;
      if (this.k >= this.path.length) { this.node = e.to; this.path = []; }
    }
    const p = this.position;
    const noisy = offset(p.lat, p.lon, rand() * 6, rand() * 360); // GPS noise: the location sink snaps it back to the road
    this.send({ type: 'ping', lat: noisy.lat, lon: noisy.lon });
    if (this.path.length) return;
    if (this.state === 'IDLE') { this.goTo(centralNode(3)); return; }
    if (this.state === 'TO_RESTAURANT') {
      const d = (await api('GET', '/couriers/me/delivery', this.token)).json;
      if (!d) { this.state = 'IDLE'; return; }
      for (const o of d.orders.filter((x) => x.status === 'READY')) await api('POST', `/deliveries/${d.delivery_id}/pickup`, this.token, { order_id: o.order_id });
      const after = (await api('GET', '/couriers/me/delivery', this.token)).json;
      if (after?.status === 'PICKED_UP') { this.state = 'DELIVERING'; this.stops = this.job.stops.filter((s) => after.orders.some((o) => o.order_id === s.order_id)); this.nextStop(); }
      return; // else wait at the counter for the food
    }
    if (this.state === 'DELIVERING') {
      const s = this.stops.shift();
      await api('POST', `/deliveries/${this.job.delivery_id}/deliver`, this.token, { order_id: s.order_id });
      if (this.stops.length) this.nextStop();
      else { this.state = 'IDLE'; this.job = null; this.goTo(centralNode(3)); }
    }
  }
  nextStop() { const s = this.stops[0]; this.goTo(graph.nearestNode(s.lat, s.lon).index); }
}

// ================================================================ restaurant tablets (seeded restaurants)
const ownerTokens = new Map();
const tokenFor = (owner) => { if (!ownerTokens.has(owner)) ownerTokens.set(owner, issueToken(owner, config.authSecret)); return ownerTokens.get(owner); };
const handled = new Set();
setInterval(async () => {
  try {
    const { rows } = await pool.query(
      `SELECT o.order_id, o.status, o.ready_at, r.owner_id, r.avg_prep_min FROM orders o JOIN restaurants r USING (restaurant_id)
        WHERE r.owner_id LIKE 'own\\_%' AND o.status IN ('PAID', 'ACCEPTED', 'PREPARING') AND o.created_at > now() - interval '1 hour'`);
    for (const o of rows) {
      const t = tokenFor(o.owner_id);
      const key = `${o.order_id}:${o.status}`;
      if (handled.has(key)) continue;
      if (o.status === 'PAID') {
        handled.add(key);
        setTimeout(() => api('POST', `/orders/${o.order_id}/${rand() < 0.95 ? 'accept' : 'reject'}`, t,
          { prep_minutes: Number(((o.avg_prep_min / SPEEDUP / 4) * (0.7 + rand() * 0.6)).toFixed(2)), reason: 'too busy' }), 1000 + rand() * 3000);
      } else if (o.status === 'ACCEPTED') {
        handled.add(key);
        await api('POST', `/orders/${o.order_id}/preparing`, t);
      } else if (o.status === 'PREPARING' && new Date(o.ready_at) <= new Date()) {
        handled.add(key);
        await api('POST', `/orders/${o.order_id}/ready`, t);
      }
    }
  } catch (e) { console.error('[sim tablets]', e.message); }
}, 1500);

// ================================================================ consumers
const restaurants = (await pool.query(`SELECT r.restaurant_id, r.lat, r.lon, array_agg(m.item_id) AS items FROM restaurants r JOIN menu_items m USING (restaurant_id)
  WHERE r.owner_id LIKE 'own\\_%' GROUP BY r.restaurant_id`)).rows;
const consumers = [];
for (let i = 0; i < 8; i++) consumers.push((await api('POST', '/users', null, { name: `Hungry ${i}`, role: 'CONSUMER' })).json);
let placed = 0;
setInterval(async () => {
  try {
    const c = consumers[Math.floor(rand() * consumers.length)];
    const dropNode = graph.nodes[centralNode(3)];
    const near = restaurants.filter((r) => haversine(r.lat, r.lon, dropNode.lat, dropNode.lon) < 3000);
    if (!near.length) return;
    const r = near[Math.floor(rand() * near.length)];
    const items = [...new Set([r.items[Math.floor(rand() * r.items.length)], r.items[Math.floor(rand() * r.items.length)]])].map((x) => ({ item_id: x, qty: 1 + Math.floor(rand() * 2) }));
    const res = await api('POST', '/orders', c.token, { restaurant_id: r.restaurant_id, items, drop: { lat: dropNode.lat, lon: dropNode.lon } });
    if (res.status === 201) placed++;
  } catch (e) { console.error('[sim consumers]', e.message); }
}, Math.max(1000, 60_000 / Math.max(ORDERS_PER_MIN, 0.01)));
setInterval(() => console.log(`[sim] ${placed} background orders placed`), 60_000).unref();

for (let i = 1; i <= COURIERS; i++) { await new Courier(i).start(); await sleep(50); }
await pool.query('SELECT 1');
console.log(`[sim] ${COURIERS} couriers online, ${restaurants.length} restaurant tablets, ${ORDERS_PER_MIN} orders/min (speed-up x${SPEEDUP})`);
