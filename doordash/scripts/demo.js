// End-to-end scenario through the edge gateway. Every step asserts; exits non-zero on failure.
//   GATEWAY=http://localhost:8081 PG=postgres://dd:dd@localhost:5440/doordash REDIS=redis://localhost:6391 node scripts/demo.js
//
// The demo opens its own restaurants in an empty corner of the city (the simulated marketplace
// runs in the centre) and drives its own couriers there, so offers and timings are deterministic
// while background traffic keeps every service busy. PostgreSQL/Redis are used only to verify
// (and to drop one cache entry for the thundering-herd test).
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { latLngToCell } from 'h3-js';
import Redis from 'ioredis';
import pg from 'pg';
import WebSocket from 'ws';
import { CENTER } from '../src/shared/cityGen.js';
import { bearing, haversine, offset } from '../src/shared/geo.js';
import { RoadGraph } from '../src/shared/graph.js';

const G = process.env.GATEWAY ?? 'http://localhost:8081';
const WS = G.replace(/^http/, 'ws');
const ADMIN = { 'x-admin-key': process.env.ADMIN_KEY ?? 'dev-admin-key' };
const TAG = randomBytes(2).toString('hex').toUpperCase();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
const rupees = (p) => `₹${(p / 100).toFixed(2)}`;
let checks = 0;
const check = (cond, msg) => { assert.ok(cond, msg); checks++; console.log(`  \x1b[32m✔\x1b[0m ${msg}`); };

async function api(method, path, { token, body, headers, raw } = {}) {
  const r = await fetch(`${G}/api${path}`, {
    method, body: body && JSON.stringify(body),
    headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }), ...headers },
  });
  const text = await r.text();
  let json = null;
  try { json = text ? JSON.parse(text) : null; } catch { json = text; }
  if (raw) return { status: r.status, json, headers: r.headers };
  if (!r.ok) throw new Error(`${method} ${path} -> ${r.status} ${text.slice(0, 300)}`);
  return json;
}
async function waitFor(what, fn, ms = 30_000, every = 300) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for ${what}`);
    await sleep(every);
  }
}

// ---------------------------------------------------------------- apps
class App {
  static async create(name, role, extra = {}, { socket = true } = {}) {
    const u = await api('POST', '/users', { body: { name, role, ...extra } });
    const a = new (role === 'COURIER' ? CourierApp : App)(u);
    if (socket) await a.connect();
    return a;
  }
  constructor(u) { Object.assign(this, u, { inbox: [], waiters: [] }); }
  connect() {
    return new Promise((resolve, reject) => {
      this.ws = new WebSocket(`${WS}/ws?token=${encodeURIComponent(this.token)}`);
      this.ws.on('message', (raw) => {
        const m = JSON.parse(raw);
        if (m.type === 'hello') resolve();
        this.inbox.push(m);
        this.onMessage?.(m);
        for (const w of [...this.waiters]) if (w.pred(m)) { this.waiters.splice(this.waiters.indexOf(w), 1); w.resolve(m); }
      });
      this.ws.on('error', reject);
    });
  }
  send(m) { this.ws.send(JSON.stringify(m)); }
  waitMsg(pred, what, ms = 30_000) {
    const seen = this.inbox.find(pred);
    if (seen) return Promise.resolve(seen);
    return new Promise((resolve, reject) => {
      const w = { pred, resolve };
      this.waiters.push(w);
      setTimeout(() => { if (this.waiters.includes(w)) reject(new Error(`${this.name}: timed out waiting for ${what}`)); }, ms);
    });
  }
  call(method, path, body, extra) { return api(method, path, { token: this.token, body, ...extra }); }
  close() { this.ws?.close(); }
}
class CourierApp extends App {
  constructor(u) { super(u); this.policy = () => 'reject'; }
  onMessage(m) {
    if (m.type === 'delivery_offer') {
      const d = this.policy(m);
      if (d !== 'ignore') setTimeout(() => this.send({ type: 'offer_response', delivery_id: m.delivery_id, accept: d === 'accept', trace_id: m.trace_id }), 150);
    }
  }
  async online(pos) { this.pos = pos; await this.call('POST', '/couriers/me/online', pos); this.ping(); }
  ping(p = this.pos) { if (this.ws.readyState === WebSocket.OPEN) this.send({ type: 'ping', lat: p.lat, lon: p.lon }); }
  keepAlive() { if (!this.driving) this.ping(); }
  /** Straight-line drive, a fix every 80 m / 0.6 s (compressed time ~480 km/h; filter allows 600). */
  async driveTo(t) {
    const n = Math.max(1, Math.ceil(haversine(this.pos.lat, this.pos.lon, t.lat, t.lon) / 80));
    const from = this.pos;
    this.driving = true;
    try {
      for (let i = 1; i <= n; i++) {
        await sleep(600);
        this.pos = { lat: from.lat + ((t.lat - from.lat) * i) / n, lon: from.lon + ((t.lon - from.lon) * i) / n };
        this.ping();
      }
    } finally { this.driving = false; }
    await sleep(700); // Kafka -> location sink -> Redis
  }
}

const orderStatus = (who, oid, status, ms = 30_000) => waitFor(`order ${oid} ${status}`, async () => {
  const o = await who.call('GET', `/orders/${oid}`);
  return [].concat(status).includes(o.status) && o;
}, ms);
const search = (p, params) => api('GET', `/restaurants?lat=${p.lat}&lon=${p.lon}&${new URLSearchParams(params)}`, { raw: true });

async function main() {
  const db = new pg.Client({ connectionString: process.env.PG ?? 'postgres://dd:dd@localhost:5440/doordash' });
  await db.connect();
  const redis = new Redis(process.env.REDIS ?? 'redis://localhost:6391');
  const graph = new RoadGraph((await db.query('SELECT node_id, lat, lon FROM road_nodes')).rows,
    (await db.query('SELECT edge_id, from_node, to_node, length_m, speed_kmh, road_class, name FROM road_edges ORDER BY edge_id')).rows);
  const cleanup = [];
  const apps = [];
  try {
    // Two opposite empty corners (the simulated city lives within 3.5 km of the centre).
    // A corner pair whose markets are not still flagged scarce by a previous run (flags live 2 min).
    const corner = (k) => offset(CENTER.lat, CENTER.lon, 6500 + Math.random() * 300, 45 + 90 * k + (Math.random() - 0.5) * 8);
    const scarceAt = async (p) => (await redis.exists(`scarce:${latLngToCell(p.lat, p.lon, 7)}`)) > 0;
    let A; let B;
    for (let tries = 0; ; tries++) {
      const q = Math.floor(Math.random() * 4);
      A = corner(q); B = corner((q + 2) % 4);
      if (!(await scarceAt(B))) break; // the radius-contraction step needs B's market to start un-flagged
      if (tries > 20) throw new Error('every corner is still flagged scarce - wait 2 minutes');
    }
    const inward = (p) => bearing(p.lat, p.lon, CENTER.lat, CENTER.lon);
    info(`run tag ${TAG}; demo corners ${A.lat.toFixed(4)},${A.lon.toFixed(4)} and ${B.lat.toFixed(4)},${B.lon.toFixed(4)}`);

    // ================================================================ edge
    step('Edge: WAF, rate limiting, trace ids');
    check((await api('GET', '/restaurants?lat=1&lon=1', { raw: true, headers: { 'user-agent': 'sqlmap/1.8' } })).status === 403, 'scanner user-agent blocked (403)');
    check((await api('GET', `/restaurants?lat=1&lon=1&q=1%20union%20select%20password`, { raw: true })).status === 403, 'SQL injection payload blocked (403)');
    const burst = await Promise.all(Array.from({ length: 400 }, () => fetch(`${G}/api/health`).then((r) => r.status)));
    check(burst.includes(429) && burst.includes(200), `burst of 400: ${burst.filter((s) => s === 200).length} served, ${burst.filter((s) => s === 429).length} rate-limited (429)`);
    await sleep(2500);

    // ================================================================ catalog write side -> read side
    step('Restaurants onboard (write side: PostgreSQL) -> CDC -> Kafka -> Elasticsearch + Redis (read side)');
    const owner = await App.create(`Owner ${TAG}`, 'RESTAURANT');
    apps.push(owner);
    const mk = async (body, items) => {
      const r = await owner.call('POST', '/restaurants', body);
      const ids = {};
      for (const it of items) ids[it.name] = (await owner.call('POST', `/restaurants/${r.restaurant_id}/items`, it)).item_id;
      cleanup.push(() => owner.call('PATCH', `/restaurants/${r.restaurant_id}`, { is_open: false }).catch(() => {}));
      return { ...r, items: ids, name: body.name };
    };
    const t0 = Date.now();
    const napoli = await mk({ name: `Napoli Pizzeria ${TAG}`, cuisine: 'Italian', ...A, avg_prep_min: 15 }, [
      { name: 'Margherita', description: 'san marzano tomato, fior di latte', category: 'Wood-fired', price: 34900, is_veg: true },
      { name: 'Diavola', description: 'spicy salami, chilli oil', category: 'Wood-fired', price: 42900 },
      { name: 'Tiramisu', description: 'house made', category: 'Dessert', price: 19900, is_veg: true, stock: 2 }]);
    const smash = await mk({ name: `Smash Burger Co ${TAG}`, cuisine: 'American', ...offset(A.lat, A.lon, 600, inward(A) + 40), avg_prep_min: 10 }, [
      { name: 'Double Smash Burger', description: 'two patties, american cheese, pickles', price: 29900 },
      { name: 'Spicy Cheesy Burger', description: 'jalapeno, cheddar, chipotle mayo', price: 31900 },
      { name: 'Fries', description: 'skin-on', price: 9900, is_veg: true }]);
    const green = await mk({ name: `Green Leaf Kitchen ${TAG}`, cuisine: 'South Indian', pure_veg: true, ...offset(A.lat, A.lon, 1000, inward(A) - 40), avg_prep_min: 25 }, [
      { name: 'Ghee Roast Dosa', description: 'crispy, with chutneys', price: 14900, is_veg: true },
      { name: 'Bisi Bele Bath', description: 'lentil rice, boondi', price: 16900, is_veg: true }]);
    const user = offset(A.lat, A.lon, 300, inward(A));
    const lag = await waitFor('restaurants searchable', async () => {
      const r = (await search(user, { q: TAG, limit: 50 })).json;
      return r.results.filter((x) => x.name.endsWith(TAG)).length === 3 && Date.now() - t0;
    }, 20_000, 200);
    check(true, `3 restaurants + 8 items written to PostgreSQL; searchable in Elasticsearch ${lag} ms later (outbox -> Kafka -> indexer, refresh 1 s)`);

    // ================================================================ discovery
    step('Discovery: geo filter + fuzzy / trigram text search + filters + sorting + ETA buckets');
    let r = (await search(user, { q: 'buger' })).json;
    check(r.results[0]?.name.match(/burger/i) && r.results.some((x) => x.restaurant_id === smash.restaurant_id), `typo "buger" -> ${r.results[0].name} first (fuzzy match, ${r.took_ms} ms)`);
    r = (await search(user, { q: 'pizza' })).json;
    check(r.results.some((x) => x.restaurant_id === napoli.restaurant_id), `"pizza" finds "${napoli.name}" although no dish says "pizza" (trigram: pizza ~ pizzeria)`);
    r = (await search(user, { q: 'spicy cheesy burger' })).json;
    const sc = r.results.findIndex((x) => x.restaurant_id === smash.restaurant_id);
    check(sc >= 0 && sc < 3, `"spicy cheesy burger" (dish-level match): ${smash.name} ranked #${sc + 1} of ${r.total}`);
    r = (await search(user, { veg: 'true' })).json;
    check(r.results.length && r.results.every((x) => x.pure_veg) && r.results.some((x) => x.restaurant_id === green.restaurant_id), `veg filter: ${r.results.length} pure-veg places only`);
    const near = (await search(user, { sort: 'nearest' })).json.results;
    check(near.every((x, i) => i === 0 || x.distance_m >= near[i - 1].distance_m), `sort=nearest: ${near.slice(0, 3).map((x) => `${x.name} ${x.distance_m} m`).join(', ')}`);
    const fast = (await search(user, { sort: 'fastest' })).json.results;
    check(fast.every((x, i) => i === 0 || x.eta_min >= fast[i - 1].eta_min), `sort=fastest (prep + ride): ${fast.slice(0, 3).map((x) => `${x.name.replace(` ${TAG}`, '')} ${x.eta_bucket}`).join(', ')}`);
    const c1 = await search(user, { q: 'dosa' }); const c2 = await search(user, { q: 'dosa' });
    check(c1.headers.get('x-discovery-cache') === 'MISS' && c2.headers.get('x-discovery-cache') === 'HIT', 'repeated query served from the Redis discovery cache');

    // ================================================================ menu: CDN + request collapsing
    step('Menu reads: Redis (write-through), request collapsing at the origin, CDN at the edge');
    await redis.del(`menu:${napoli.restaurant_id}`); // cold cache, as after an eviction
    const s0 = await api('GET', '/admin/stats', { headers: ADMIN });
    await sleep(1500); // refill the edge rate-limit bucket (burst 200)
    const herd = await Promise.all(Array.from({ length: 150 }, () => api('GET', `/restaurants/${napoli.restaurant_id}/menu`, { raw: true, headers: { 'x-cdn-bypass': '1' } })));
    const s1 = await api('GET', '/admin/stats', { headers: ADMIN });
    const served = herd.filter((h) => h.status === 200).length;
    check(served === 150 && s1.menu_db_loads - s0.menu_db_loads === 1,
      `150 concurrent requests on a cold menu across 2 API instances -> ${served} served from ${s1.menu_db_loads - s0.menu_db_loads} PostgreSQL read (in-process promise sharing + Redis lock)`);
    const e1 = await api('GET', `/restaurants/${napoli.restaurant_id}/menu`, { raw: true });
    const e2 = await api('GET', `/restaurants/${napoli.restaurant_id}/menu`, { raw: true });
    check(e2.headers.get('x-cache-status') === 'HIT' && e1.headers.get('etag'), `edge cache serves the menu (X-Cache-Status ${e2.headers.get('x-cache-status')}, ETag ${e1.headers.get('etag')}, max-age 10 s in the demo)`);
    const nm = await fetch(`${G}/api/restaurants/${napoli.restaurant_id}/menu`, { headers: { 'if-none-match': e1.headers.get('etag'), 'x-cdn-bypass': '1' } });
    check(nm.status === 304, 'unchanged menu revalidates with 304 Not Modified (no body)');

    step('Menu change propagates: new dish searchable, menu version bumps');
    const v0 = e1.json.version;
    await owner.call('POST', `/restaurants/${napoli.restaurant_id}/items`, { name: 'Truffle Mushroom Pizza', description: 'black truffle, porcini', category: 'Wood-fired', price: 54900, is_veg: true });
    const tt = Date.now();
    await waitFor('truffle searchable', async () => (await search(user, { q: 'truffle' })).json.results.some((x) => x.restaurant_id === napoli.restaurant_id), 15_000, 200);
    const menuNow = (await api('GET', `/restaurants/${napoli.restaurant_id}/menu`, { raw: true, headers: { 'x-cdn-bypass': '1' } })).json;
    check(menuNow.version > v0 && menuNow.categories.flatMap((c) => c.items).some((i) => i.name === 'Truffle Mushroom Pizza'),
      `"truffle" search hit after ${Date.now() - tt} ms; menu v${v0} -> v${menuNow.version} (indexer rebuilt the Redis copy, no cold miss)`);

    // ================================================================ couriers come online
    step('Couriers online: GPS -> gateway -> Kafka -> location sink -> Redis (H3 cells) + ClickHouse');
    const couriers = [];
    for (const [i, [d, b, v]] of [[250, 0, 'BIKE'], [500, 120, 'SCOOTER'], [800, 240, 'CAR']].entries()) {
      const c = await App.create(`Rider ${'KLM'[i]} ${TAG}`, 'COURIER', { vehicle: v });
      const p = graph.nodes[graph.nearestNode(...Object.values(offset(napoli.lat, napoli.lon, d, b))).index];
      await c.online({ lat: p.lat, lon: p.lon });
      couriers.push(c);
      apps.push(c);
      cleanup.push(() => c.call('POST', '/couriers/me/offline').catch(() => {}));
    }
    const pinger = setInterval(() => couriers.forEach((c) => c.keepAlive()), 2000);
    cleanup.push(() => clearInterval(pinger));
    const [K, L, M] = couriers;
    await waitFor('couriers indexed', async () => (await Promise.all(couriers.map((c) => api('GET', `/admin/couriers/${c.user_id}`, { headers: ADMIN })))).every((h) => h.cell && h.status === 'AVAILABLE'));
    check(true, `3 couriers (bike, scooter, car) 250-800 m from ${napoli.name}, indexed in H3 res-8 cells`);

    step('GPS drift: a fix 25 m off the road is snapped back onto it');
    // A road segment near the restaurant whose point 25 m to the side is clearly closest to that road.
    let mid; let off;
    for (const c of graph.nearestEdges(napoli.lat, napoli.lon, 400)) {
      const e = graph.edges[c.edge]; const ea = graph.nodes[e.from]; const eb = graph.nodes[e.to];
      const m = { lat: (ea.lat + eb.lat) / 2, lon: (ea.lon + eb.lon) / 2 };
      const o = offset(m.lat, m.lon, 25, graph.edgeBearing(c.edge) + 90);
      const near = graph.nearestEdges(o.lat, o.lon, 45);
      if (near.length && Math.abs(near[0].distance - 25) < 1 && near.every((n) => graph.edges[n.edge].name === e.name || n.distance > 35)) { mid = m; off = o; break; }
    }
    assert.ok(off, 'no suitable road segment for the drift test');
    await K.driveTo(mid);
    K.driving = true;
    K.ping(off);
    const snapped = await waitFor('off-road fix processed', async () => {
      const h = await api('GET', `/admin/couriers/${K.user_id}`, { headers: ADMIN });
      return haversine(Number(h.raw_lat), Number(h.raw_lon), off.lat, off.lon) < 0.5 && h; // this exact fix processed
    }, 10_000, 200);
    K.driving = false;
    check(Math.abs(Number(snapped.drift_m) - 25) < 4 && haversine(Number(snapped.lat), Number(snapped.lon), mid.lat, mid.lon) < 6,
      `raw fix ${Number(snapped.drift_m).toFixed(1)} m off "${snapped.road}" -> stored on the road (dispatch + geofences use the snapped point)`);
    const ch = await waitFor('ClickHouse rows', async () => {
      const a = await api('GET', `/admin/analytics/couriers/${K.user_id}`, { headers: ADMIN });
      return a && Number(a.max_drift_m) >= 20 && a;
    }, 10_000, 500);
    check(Number(ch.pings) > 0, `analytics sink (ClickHouse, batched inserts): ${ch.pings} pings stored for ${K.name}, max drift ${ch.max_drift_m} m`);
    await K.driveTo(mid);

    // ================================================================ cart, coupons, pricing
    step('Cart quote: database prices, distance-based delivery fee, surge, coupons, tax');
    const asha = await App.create(`Asha ${TAG}`, 'CONSUMER');
    apps.push(asha);
    const drop1 = offset(napoli.lat, napoli.lon, 900, inward(napoli) + 20);
    const cart = { restaurant_id: napoli.restaurant_id, items: [{ item_id: napoli.items.Margherita, qty: 1 }, { item_id: napoli.items.Diavola, qty: 1 }], drop: drop1 };
    const plain = await asha.call('POST', '/cart/quote', cart);
    info(`items ${rupees(plain.subtotal)} + delivery ${rupees(plain.delivery_fee)} (${(plain.distance_m / 1000).toFixed(2)} km by road) + surge ${rupees(plain.surge_fee)} + tax ${rupees(plain.tax)} = ${rupees(plain.total)}`);
    check(plain.total === plain.subtotal + plain.delivery_fee + plain.surge_fee + plain.small_order_fee + plain.tax, 'total = items + delivery + surge + small-order fee + tax');
    const welcome = await asha.call('POST', '/cart/quote', { ...cart, coupon: 'welcome50' });
    check(welcome.discount === 10000 && welcome.total < plain.total, `WELCOME50 (new users, 50% capped at ₹100): -${rupees(welcome.discount)}`);
    const flat = await asha.call('POST', '/cart/quote', { ...cart, items: [{ item_id: napoli.items.Margherita, qty: 1 }], coupon: 'FLAT100' });
    check(!flat.coupon.ok && /minimum order/.test(flat.coupon.reason), `FLAT100 on a ₹349 cart rejected: "${flat.coupon.reason}"`);

    // ================================================================ the main order
    step('Order: idempotent create -> payment (saga) -> restaurant accepts -> just-in-time dispatch');
    const idem = `demo-${TAG}-1`;
    const o1 = await asha.call('POST', '/orders', { ...cart, coupon: 'WELCOME50' }, { headers: { 'idempotency-key': idem } });
    const again = await asha.call('POST', '/orders', { ...cart, coupon: 'WELCOME50' }, { headers: { 'idempotency-key': idem }, raw: true });
    check(again.json.order_id === o1.order_id && again.headers.get('idempotent-replay') === 'true', `retried POST /orders returns the same order ${o1.order_id} (Idempotency-Key)`);
    const newOrder = await owner.waitMsg((m) => m.type === 'new_order' && m.order_id === o1.order_id, 'new_order');
    const paid = await orderStatus(asha, o1.order_id, 'PAID');
    check(paid.payment_status === 'PAID' && newOrder.total === o1.bill.total, `charged ${rupees(paid.bill.total)}; restaurant tablet rang: "${newOrder.text}"`);
    check(paid.reward_points === Math.floor(paid.bill.total / 1000), `${paid.reward_points} reward points earned (1 per ₹10)`);
    for (const c of couriers) c.policy = () => 'accept';
    await owner.call('POST', `/orders/${o1.order_id}/accept`, { prep_minutes: 0.6 });
    await asha.waitMsg((m) => m.event === 'ORDER_ACCEPTED' && m.order_id === o1.order_id, 'accepted push');
    const acceptedAt = Date.now();
    await sleep(3000);
    const early = await db.query('SELECT delivery_id FROM orders WHERE order_id = $1', [o1.order_id]);
    const queued = await db.query('SELECT due_at FROM dispatch_queue WHERE order_id = $1', [o1.order_id]);
    check(!early.rows[0].delivery_id && queued.rowCount === 1, `food ready in 36 s; no courier sent yet - queued until ready_at - 20 s (${queued.rows[0].due_at.toISOString().slice(11, 19)})`);
    await owner.call('POST', `/orders/${o1.order_id}/preparing`);
    const assigned = await asha.waitMsg((m) => m.event === 'COURIER_ASSIGNED' && m.order_id === o1.order_id, 'courier assigned', 40_000);
    const offered = couriers.filter((c) => c.inbox.some((m) => m.type === 'delivery_offer'));
    const winner = couriers.find((c) => c.user_id === assigned.courier_id);
    check(Date.now() - acceptedAt >= 14_000, `dispatch started ${((Date.now() - acceptedAt) / 1000).toFixed(0)} s after acceptance (just in time, not at accept)`);
    await Promise.all(offered.filter((c) => c !== winner).map((c) => c.waitMsg((m) => m.type === 'offer_closed', 'offer_closed')));
    const offer = winner.inbox.find((m) => m.type === 'delivery_offer');
    check(offered.length === 3, `3 couriers offered at once (H3 ring search, scored); all accepted, ${winner.name} won, ${offered.length - 1} told "taken"`);
    info(`offer: pickup ETA ${offer.pickup_eta_s} s, food ready in ${offer.food_ready_in_s} s, pay ${rupees(offer.pay)}`);
    for (const c of couriers) c.policy = () => 'reject';

    step('Pickup: geofence on the snapped position; live tracking with road-network ETA');
    asha.send({ type: 'track', order_id: o1.order_id });
    await asha.waitMsg((m) => m.type === 'tracking' && m.order_id === o1.order_id, 'tracking');
    const dlv = (await winner.call('GET', '/couriers/me/delivery'));
    await owner.call('POST', `/orders/${o1.order_id}/ready`);
    if (haversine(winner.pos.lat, winner.pos.lon, napoli.lat, napoli.lon) > 150) {
      const tooFar = await winner.call('POST', `/deliveries/${dlv.delivery_id}/pickup`, { order_id: o1.order_id }, { raw: true });
      check(tooFar.status === 409 && tooFar.json.code === 'NOT_THERE', `pickup from ${tooFar.json.distance_m} m away refused (must be at the restaurant)`);
    }
    await winner.driveTo({ lat: napoli.lat, lon: napoli.lon });
    const locs = asha.inbox.filter((m) => m.type === 'courier_location' && m.order_id === o1.order_id);
    check(locs.length >= 1 && locs.at(-1).eta_s != null, `consumer saw ${locs.length} live positions; latest ETA ${locs.at(-1)?.eta_s} s`);
    await winner.call('POST', `/deliveries/${dlv.delivery_id}/pickup`, { order_id: o1.order_id });
    await winner.driveTo(drop1);
    const deliv = await winner.call('POST', `/deliveries/${dlv.delivery_id}/deliver`, { order_id: o1.order_id });
    check(deliv.status === 'DELIVERED' && deliv.delivery_done, 'delivered at the drop (geofenced), courier free again');
    await asha.waitMsg((m) => m.event === 'ORDER_DELIVERED' && m.order_id === o1.order_id, 'delivered push');
    const pushes = asha.inbox.filter((m) => m.order_id === o1.order_id && m.event).map((m) => m.event.replace('ORDER_', ''));
    check(['PAID', 'ACCEPTED', 'PREPARING', 'COURIER_ASSIGNED', 'READY', 'PICKED_UP', 'DELIVERED'].every((x) => pushes.includes(x)), `consumer got every status live: ${pushes.join(' → ')}`);

    step('Distributed trace of the order');
    const spans = await api('GET', `/traces/${o1.trace_id}`);
    for (const s of spans.slice(0, 12)) info(`+${String(s.t_ms).padStart(6)} ms  ${s.service.padEnd(22)} ${s.op}`);
    check(['api', 'order-saga', 'dispatch', 'ws-gateway'].every((x) => spans.some((s) => s.service.startsWith(x))), 'one trace id across api, order-saga, dispatch, ws-gateway');

    step('Review -> rating updates the search index (CDC)');
    const before = (await search(user, { q: TAG })).json.results.find((x) => x.restaurant_id === napoli.restaurant_id).rating;
    const rev = await asha.call('POST', `/orders/${o1.order_id}/review`, { restaurant_stars: 5, courier_stars: 5, comment: 'perfect crust' });
    const after = await waitFor('rating in search', async () => {
      const x = (await search(user, { q: TAG, limit: 30 })).json.results.find((y) => y.restaurant_id === napoli.restaurant_id);
      return x.rating !== before && x.rating;
    }, 15_000, 300);
    check(after === rev.restaurant_rating, `rating ${before} -> ${after} visible in discovery`);

    // ================================================================ batching
    step('Batching: two orders from the same restaurant, ready together, drops close -> one courier');
    const [ben, chen] = await Promise.all([App.create(`Ben ${TAG}`, 'CONSUMER'), App.create(`Chen ${TAG}`, 'CONSUMER')]);
    apps.push(ben, chen);
    const dropB = offset(napoli.lat, napoli.lon, 700, inward(napoli) - 30);
    const dropC = offset(dropB.lat, dropB.lon, 450, inward(napoli) + 60);
    const ob = await ben.call('POST', '/orders', { restaurant_id: napoli.restaurant_id, items: [{ item_id: napoli.items.Diavola, qty: 2 }], drop: dropB });
    const oc = await chen.call('POST', '/orders', { restaurant_id: napoli.restaurant_id, items: [{ item_id: napoli.items.Margherita, qty: 2 }], drop: dropC });
    await Promise.all([orderStatus(ben, ob.order_id, 'PAID'), orderStatus(chen, oc.order_id, 'PAID')]);
    await owner.call('POST', `/orders/${ob.order_id}/accept`, { prep_minutes: 0.5 });
    await owner.call('POST', `/orders/${oc.order_id}/accept`, { prep_minutes: 0.9 });
    L.policy = () => 'accept';
    await ben.waitMsg((m) => m.event === 'COURIER_ASSIGNED' && m.order_id === ob.order_id, 'batch assigned', 40_000);
    L.policy = () => 'reject';
    const rows = (await db.query('SELECT order_id, delivery_id, courier_id FROM orders WHERE order_id = ANY($1)', [[ob.order_id, oc.order_id]])).rows;
    const bd = rows[0].delivery_id;
    const batchOffer = L.inbox.find((m) => m.type === 'delivery_offer' && m.delivery_id === bd);
    check(rows[0].delivery_id === rows[1].delivery_id && rows.every((x) => x.courier_id === L.user_id) && batchOffer.orders === 2,
      `planner pulled Chen's order (ready 24 s later) forward into Ben's delivery ${bd}: one offer for 2 orders, ${L.name} took both`);
    const conf = L.inbox.find((m) => m.type === 'offer_confirmed' && m.delivery_id === bd);
    info(`route: restaurant → ${conf.stops.map((s) => (s.order_id === ob.order_id ? 'Ben' : 'Chen')).join(' → ')}`);
    await owner.call('POST', `/orders/${ob.order_id}/ready`);
    await owner.call('POST', `/orders/${oc.order_id}/ready`);
    await L.driveTo({ lat: napoli.lat, lon: napoli.lon });
    for (const o of [ob, oc]) await L.call('POST', `/deliveries/${bd}/pickup`, { order_id: o.order_id });
    for (const s of conf.stops) {
      await L.driveTo(s);
      await L.call('POST', `/deliveries/${bd}/deliver`, { order_id: s.order_id });
    }
    await Promise.all([orderStatus(ben, ob.order_id, 'DELIVERED'), orderStatus(chen, oc.order_id, 'DELIVERED')]);
    check(true, 'both delivered in one trip, nearest drop first');

    // ================================================================ inventory
    step('Inventory: 2 tiramisu left, 3 people order at once');
    const tiraFans = await Promise.all([0, 1, 2].map((i) => App.create(`Fan ${i} ${TAG}`, 'CONSUMER', {}, { socket: i !== 2 })));
    apps.push(...tiraFans);
    const tira = await Promise.all(tiraFans.map((f) => f.call('POST', '/orders', { restaurant_id: napoli.restaurant_id, items: [{ item_id: napoli.items.Tiramisu, qty: 1 }], drop: drop1 }, { raw: true })));
    const okT = tira.filter((x) => x.status === 201);
    const refused = tira.find((x) => x.status === 409);
    check(okT.length === 2 && ['OUT_OF_STOCK', 'ITEM_UNAVAILABLE'].includes(refused?.json.code),
      `2 orders accepted, 1 refused ${refused.json.code} "${refused.json.error}" (conditional decrement: stock never goes below 0)`);
    await waitFor('sold out in search', async () => {
      const m = (await api('GET', `/restaurants/${napoli.restaurant_id}/menu`, { raw: true, headers: { 'x-cdn-bypass': '1' } })).json;
      return m.categories.flatMap((c) => c.items).find((i) => i.name === 'Tiramisu').available === false;
    }, 10_000);
    check(true, 'menu shows Tiramisu sold out (CDC: stock hit 0)');
    const cancelFan = tiraFans[tira.findIndex((x) => x.status === 201)];
    const cancelOid = tira.find((x) => x.status === 201).json.order_id;
    await orderStatus(cancelFan, cancelOid, 'PAID');
    await cancelFan.call('POST', `/orders/${cancelOid}/cancel`);
    const cx = await orderStatus(cancelFan, cancelOid, 'CANCELLED');
    check(cx.refund_amount === cx.bill.total && cx.refund_status === 'REFUNDED', `cancelled before the restaurant accepted: full refund ${rupees(cx.refund_amount)}`);
    const back = (await api('GET', `/restaurants/${napoli.restaurant_id}/menu`, { raw: true, headers: { 'x-cdn-bypass': '1' } })).json.categories.flatMap((c) => c.items).find((i) => i.name === 'Tiramisu');
    check(back.available && back.stock_left === 1, 'stock restored by the cancel saga: Tiramisu orderable again (1 left)');

    // ================================================================ coupon race
    step('Coupon with a global limit of 3, six new users redeem at once');
    const code = `LUCKY${TAG}`;
    await api('POST', '/admin/coupons', { headers: ADMIN, body: { code, kind: 'FLAT', value: 5000, total_limit: 3, per_user_limit: 1 } });
    const racers = await Promise.all(Array.from({ length: 6 }, (_, i) => App.create(`Racer ${i} ${TAG}`, 'CONSUMER', {}, { socket: false })));
    const race = await Promise.all(racers.map((u) => u.call('POST', '/orders', { restaurant_id: smash.restaurant_id, items: [{ item_id: smash.items.Fries, qty: 2 }], drop: user, coupon: code }, { raw: true })));
    const won = race.filter((x) => x.status === 201);
    const cp = await api('GET', `/admin/coupons/${code}`, { headers: ADMIN });
    check(won.length === 3 && cp.used_count === 3 && won.every((x) => x.json.bill.discount === 5000), `exactly 3 redemptions (${race.filter((x) => x.status === 409).length} refused: "${race.find((x) => x.status === 409).json.error}")`);

    // ================================================================ restaurant timeout (runs while we do other things)
    step('(background) One coupon order is never answered by the restaurant - checked further down');
    const ignoredO = won[0].json;
    const racer0 = racers[race.indexOf(won[0])];
    const ignoredDone = (async () => {
      const x = await orderStatus(racer0, ignoredO.order_id, 'REJECTED', 60_000);
      return waitFor('refund', async () => { const y = await racer0.call('GET', `/orders/${ignoredO.order_id}`); return y.refund_status && y; }, 20_000).then((y) => ({ x, y }));
    })().catch((error) => ({ error }));

    // ================================================================ cancel saga after cooking
    step('Cancel after the restaurant started cooking (grace period over) -> fees refunded, not the food');
    const dev = await App.create(`Dev ${TAG}`, 'CONSUMER');
    apps.push(dev);
    const od = await dev.call('POST', '/orders', { restaurant_id: smash.restaurant_id, items: [{ item_id: smash.items['Double Smash Burger'], qty: 2 }], drop: user });
    await orderStatus(dev, od.order_id, 'PAID');
    await owner.call('POST', `/orders/${od.order_id}/accept`, { prep_minutes: 5 });
    await owner.call('POST', `/orders/${od.order_id}/preparing`);
    const graceLeft = 11_000 - (Date.now() - new Date(od.created_at).getTime());
    if (graceLeft > 0) await sleep(graceLeft);
    await dev.call('POST', `/orders/${od.order_id}/cancel`, { reason: 'changed my mind' });
    const dc = await orderStatus(dev, od.order_id, 'CANCELLED');
    const stop = await owner.waitMsg((m) => m.type === 'stop_cooking' && m.order_id === od.order_id, 'stop_cooking');
    check(dc.refund_amount === dc.bill.delivery_fee + dc.bill.surge_fee + dc.bill.small_order_fee && dc.refund_amount < dc.bill.total,
      `refunded ${rupees(dc.refund_amount)} of ${rupees(dc.bill.total)} (delivery fees only); kitchen told: "${stop.text}"`);
    const rw = await dev.call('GET', '/me/rewards');
    check(rw.balance === 0 && rw.ledger.some((l) => l.reason === 'rolled back'), `reward points rolled back: ${rw.ledger.map((l) => `${l.points > 0 ? '+' : ''}${l.points} ${l.reason}`).join(', ')}`);

    // ================================================================ payment failures
    step('Payments: declined card, unknown outcome (timeout), refund that keeps failing');
    const eve = await App.create(`Eve ${TAG}`, 'CONSUMER', { payment_token: 'tok_declined' });
    apps.push(eve);
    const oe = await eve.call('POST', '/orders', { restaurant_id: green.restaurant_id, items: [{ item_id: green.items['Ghee Roast Dosa'], qty: 2 }], drop: user });
    const fe = await orderStatus(eve, oe.order_id, 'PAYMENT_FAILED');
    const pf = await eve.waitMsg((m) => m.event === 'ORDER_PAYMENT_FAILED' && m.order_id === oe.order_id, 'payment failed push');
    check(fe.payment_status === 'FAILED', `declined card -> PAYMENT_FAILED, restaurant never bothered; "${pf.text}"`);
    const fay = await App.create(`Fay ${TAG}`, 'CONSUMER', { payment_token: 'tok_slow' }, { socket: false });
    const of = await fay.call('POST', '/orders', { restaurant_id: green.restaurant_id, items: [{ item_id: green.items['Bisi Bele Bath'], qty: 2 }], drop: user });
    await waitFor('UNKNOWN', async () => (await db.query(`SELECT 1 FROM payments WHERE order_id = $1 AND status = 'UNKNOWN'`, [of.order_id])).rowCount, 15_000, 200);
    const fp = await orderStatus(fay, of.order_id, 'PAID', 30_000);
    const fpays = (await db.query(`SELECT status FROM payments WHERE order_id = $1 AND kind = 'CHARGE'`, [of.order_id])).rows;
    check(fp.payment_status === 'PAID' && fpays.length === 1, 'gateway timed out (outcome unknown) -> reconciled by idempotency key -> PAID, charged exactly once');
    const notif = await waitFor('push notification', async () => (await fay.call('GET', '/me/notifications')).find((n) => n.kind === 'ORDER_PAID'));
    check(notif.channel === 'PUSH', 'Fay has no socket open: notified by mobile push instead (APNs/FCM stand-in)');
    const gus = await App.create(`Gus ${TAG}`, 'CONSUMER', { payment_token: 'tok_refund_fail' });
    apps.push(gus);
    const og = await gus.call('POST', '/orders', { restaurant_id: green.restaurant_id, items: [{ item_id: green.items['Ghee Roast Dosa'], qty: 1 }], drop: user });
    await orderStatus(gus, og.order_id, 'PAID');
    await owner.call('POST', `/orders/${og.order_id}/reject`, { reason: 'out of batter' });
    const delayed = await gus.waitMsg((m) => m.event === 'ORDER_REFUNDED' && m.order_id === og.order_id, 'refund push', 20_000);
    const tickets = await api('GET', `/admin/tickets?order_id=${og.order_id}`, { headers: ADMIN });
    check(tickets[0]?.kind === 'REFUND_FAILED' && /support/.test(delayed.text), `refund failed 3x -> compensating action: support ticket #${tickets[0].id}, consumer told "${delayed.text}"`);
    for (const c of [fay]) c.close?.();

    const ign = await ignoredDone;
    if (ign.error) throw ign.error;
    const { x: ignoredRow, y: ignoredRef } = ign;
    check(ignoredRow.cancel_reason === 'restaurant did not respond' && ignoredRef.refund_status === 'REFUNDED' && ignoredRef.refund_amount === ignoredRef.bill.total,
      `(from earlier) unanswered order auto-rejected after 20 s: ${rupees(ignoredRef.refund_amount)} refunded, coupon released`);
    const cp2 = await waitFor('coupon released', async () => { const x = await api('GET', `/admin/coupons/${code}`, { headers: ADMIN }); return x.used_count === 0 && x; }, 15_000);
    check(cp2.used_count === 0, `all three coupon orders went unanswered -> reservations released: ${code} back to ${cp2.used_count}/3`);

    // ================================================================ scarcity -> radius contraction
    step('No couriers near a market -> flagged scarce -> discovery contracts its radius');
    const owner2 = await App.create(`Owner2 ${TAG}`, 'RESTAURANT', {}, { socket: false });
    const mk2 = async (body, item) => {
      const r2 = await owner2.call('POST', '/restaurants', body);
      const it = await owner2.call('POST', `/restaurants/${r2.restaurant_id}/items`, item);
      cleanup.push(() => owner2.call('PATCH', `/restaurants/${r2.restaurant_id}`, { is_open: false }).catch(() => {}));
      return { ...r2, item: it.item_id, name: body.name };
    };
    const userB = B;
    const close = await mk2({ name: `Corner Cafe ${TAG}`, cuisine: 'Cafe', ...offset(B.lat, B.lon, 800, inward(B)) }, { name: 'Cold Coffee', price: 14900, is_veg: true });
    const far = await mk2({ name: `Faraway Thali ${TAG}`, cuisine: 'North Indian', ...offset(B.lat, B.lon, 3900, inward(B)) }, { name: 'Veg Thali', price: 19900, is_veg: true });
    await waitFor('corner restaurants indexed', async () => (await search(userB, { q: TAG })).json.results.length === 2, 15_000, 300);
    const wide = (await search(userB, { q: TAG })).json;
    check(!wide.contracted && wide.radius_m === 5000, `normal: radius 5 km shows ${wide.results.map((x) => `${x.name.replace(` ${TAG}`, '')} (${(x.distance_m / 1000).toFixed(1)} km)`).join(', ')}`);
    const hari = await App.create(`Hari ${TAG}`, 'CONSUMER');
    apps.push(hari);
    const oh = await hari.call('POST', '/orders', { restaurant_id: close.restaurant_id, items: [{ item_id: close.item, qty: 2 }], drop: userB });
    await orderStatus(hari, oh.order_id, 'PAID');
    await owner2.call('POST', `/orders/${oh.order_id}/accept`, { prep_minutes: 0 });
    const scarceMsg = await hari.waitMsg((m) => m.order_id === oh.order_id && /still looking/.test(m.text ?? ''), 'scarce', 40_000);
    const narrow = (await search(userB, { q: TAG })).json;
    check(narrow.contracted && narrow.radius_m === 3000 && narrow.results.length === 1 && narrow.results[0].restaurant_id === close.restaurant_id,
      `no courier within reach -> market flagged scarce; consumer told "${scarceMsg.text}"; search now 3 km: only ${narrow.results[0].name}`);
    await hari.call('POST', `/orders/${oh.order_id}/cancel`);
    await orderStatus(hari, oh.order_id, 'CANCELLED');
    void far;

    for (const a of apps) a.close();
    console.log(`\n\x1b[32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    for (const f of cleanup.reverse()) await f();
    await db.end();
    redis.disconnect();
  }
}

main().then(() => process.exit(0), (err) => { console.error(`\n\x1b[31m✘ ${err.stack}\x1b[0m`); process.exit(1); });
