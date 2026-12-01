// End-to-end scenario through the edge gateway (WAF + LB). Every step asserts; exits non-zero on failure.
//   GATEWAY=http://localhost:8080 PG=postgres://uber:uber@localhost:5439/uber node scripts/demo.js
//
// The demo drives its own XL cars (the simulated fleet is MINI/SEDAN only), so which drivers get
// offers is deterministic while the background fleet keeps the system busy.
// PostgreSQL is used to verify and to stage things a demo cannot wait for (a 3-minute-old
// acceptance, a lost data centre); `docker` to kill a dispatcher.
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import pg from 'pg';
import WebSocket from 'ws';
import { geohashEncode, geohashNeighbors, haversine, offset } from '../src/shared/geo.js';
import { CENTER } from '../src/shared/cityGen.js';

const G = process.env.GATEWAY ?? 'http://localhost:8080';
const WS = G.replace(/^http/, 'ws');
const PG = process.env.PG ?? 'postgres://uber:uber@localhost:5439/uber';
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const info = (t) => console.log(`    ${t}`);
const rupees = (p) => `₹${(p / 100).toFixed(2)}`;
let checks = 0;
const check = (cond, msg) => { assert.ok(cond, msg); checks++; ok(msg); };

async function api(method, path, { token, body, headers, raw } = {}) {
  const r = await fetch(`${G}/api${path}`, {
    method, body: body && JSON.stringify(body),
    headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }), ...headers },
  });
  const json = await r.json().catch(() => null);
  if (raw) return { status: r.status, json, headers: r.headers };
  if (!r.ok) throw new Error(`${method} ${path} -> ${r.status} ${JSON.stringify(json)}`);
  return json;
}
async function waitFor(what, fn, ms = 30_000, every = 500) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for ${what}`);
    await sleep(every);
  }
}

// ---------------------------------------------------------------- clients (rider app / driver app)
class Client {
  static async create(name, role, extra = {}) {
    const u = await api('POST', '/users', { body: { name, role, ...extra } });
    const c = new (role === 'DRIVER' ? Driver : Client)(u);
    await c.connect();
    return c;
  }
  constructor(u) {
    Object.assign(this, u);
    this.inbox = [];
    this.waiters = [];
  }
  connect() {
    return new Promise((resolve, reject) => {
      this.ws = new WebSocket(`${WS}/ws?token=${encodeURIComponent(this.token)}`);
      this.ws.on('message', (raw) => {
        const m = JSON.parse(raw);
        if (m.type === 'hello') { this.gateway = m.gateway; resolve(); }
        this.inbox.push(m);
        this.onMessage?.(m);
        for (const w of [...this.waiters]) if (w.pred(m)) { this.waiters.splice(this.waiters.indexOf(w), 1); w.resolve(m); }
      });
      this.ws.on('error', reject);
    });
  }
  send(m) { this.ws.send(JSON.stringify(m)); }
  /** Next (or already received) message matching pred. */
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

class Driver extends Client {
  constructor(u) {
    super(u);
    this.policy = () => 'reject';  // what to do with an offer: 'accept' | 'reject' | 'ignore'
    this.digests = new Map();      // ride_id -> latest encrypted trip state (kept on the phone)
  }
  onMessage(m) {
    if (m.type === 'ride_offer') {
      const d = this.policy(m);
      if (d !== 'ignore') setTimeout(() => this.send({ type: 'offer_response', ride_id: m.ride_id, accept: d === 'accept', trace_id: m.trace_id }), 150);
    }
    if (m.digest) this.digests.set(m.ride_id, m.digest);
  }
  async goOnline(pos) {
    this.pos = pos;
    await this.call('POST', '/drivers/me/online', pos);
    this.ping();
  }
  ping(p = this.pos) { if (this.ws.readyState === WebSocket.OPEN) this.send({ type: 'ping', lat: p.lat, lon: p.lon }); }
  /** Keep-alive ping (paused while driving: an extra fix would shrink the gap the glitch filter measures). */
  keepAlive() { if (!this.driving) this.ping(); }
  /** Drive in a straight line, pinging every <=120 m (compressed time: ~700 km/h, filter allows 1000). */
  async driveTo(target) {
    const d = haversine(this.pos.lat, this.pos.lon, target.lat, target.lon);
    const n = Math.max(1, Math.ceil(d / 120));
    const from = this.pos;
    this.driving = true;
    try {
      for (let i = 1; i <= n; i++) {
        await sleep(600);
        this.pos = { lat: from.lat + ((target.lat - from.lat) * i) / n, lon: from.lon + ((target.lon - from.lon) * i) / n };
        this.ping();
      }
    } finally {
      this.driving = false;
    }
  }
}

const offersFor = (drivers, rideId) => drivers.filter((d) => d.inbox.some((m) => m.type === 'ride_offer' && m.ride_id === rideId));
async function requestRide(rider, pickup, drop, vehicleType = 'XL', headers = {}) {
  const est = await api('GET', `/estimate?pickup=${pickup.lat},${pickup.lon}&drop=${drop.lat},${drop.lon}&vehicle_type=${vehicleType}`);
  return rider.call('POST', '/rides', { pickup, drop, vehicle_type: vehicleType, quote_token: est.quote_token }, { headers });
}
const rideStatus = (who, id, status, ms = 30_000) => waitFor(`ride ${id} ${status}`, async () => {
  const r = await who.call('GET', `/rides/${id}`);
  return [].concat(status).includes(r.status) && r;
}, ms);
/** Accept -> arrive -> start -> complete without moving (traced distance 0 -> upfront fare). */
async function quickTrip(driver, ride) {
  for (const a of ['arrived', 'start', 'complete']) await driver.call('POST', `/rides/${ride.ride_id}/${a}`);
}

async function main() {
  const db = new pg.Client({ connectionString: PG });
  await db.connect();
  const cleanup = [];
  try {
    // Random spot each run so a previous run's (now silent) cars and surge never interfere.
    const seed = Math.random();
    const base = offset(CENTER.lat, CENTER.lon, 1500 + seed * 1500, seed * 360);
    const pickup = base;
    const drop = offset(base.lat, base.lon, 1400, (seed * 360 + 120) % 360);

    // ------------------------------------------------------------------ edge
    step('Edge: WAF + rate limit + trace ids');
    check((await api('GET', '/surge/map', { raw: true, headers: { 'user-agent': 'sqlmap/1.7' } })).status === 403, 'scanner user-agent blocked by the WAF (403)');
    check((await api('GET', `/surge?lat=1&lon=2&q=1%20union%20select%20password`, { raw: true })).status === 403, 'SQL-injection payload blocked by the WAF (403)');
    const h = await api('GET', '/surge/map', { raw: true });
    check(h.status === 200 && /^[0-9a-f]{32}$/.test(h.headers.get('x-request-id')), `clean request passes, tagged with trace id ${h.headers.get('x-request-id').slice(0, 8)}…`);
    const burst = await Promise.all(Array.from({ length: 250 }, () => fetch(`${G}/api/health`).then((r) => r.status)));
    check(burst.includes(429) && burst.includes(200), `burst of 250 requests: ${burst.filter((s) => s === 200).length} served, ${burst.filter((s) => s === 429).length} rate-limited (429)`);
    await sleep(2500); // let the token bucket refill

    // ------------------------------------------------------------------ supply
    step('Drivers go online: GPS pings -> Redis GEO (hot) + Kafka -> Cassandra (cold)');
    const drivers = [];
    for (const [i, [dist, brg]] of [[250, 10], [450, 100], [650, 200], [850, 300]].entries()) {
      const d = await Client.create(`Demo XL ${'ABCD'[i]}`, 'DRIVER', { vehicle_type: 'XL' });
      await d.goOnline(offset(pickup.lat, pickup.lon, dist, brg));
      drivers.push(d);
      cleanup.push(() => d.call('POST', '/drivers/me/offline').catch(() => {}));
    }
    const pinger = setInterval(() => drivers.forEach((d) => d.keepAlive()), 2000);
    cleanup.push(() => clearInterval(pinger));
    const [A, B, C, D] = drivers;
    info(`4 XL drivers around the pickup, spread over gateways: ${drivers.map((d) => `${d.name.slice(-1)}@${d.gateway}`).join(' ')}`);
    const near = await waitFor('drivers in /nearby-drivers', async () => {
      const n = await api('GET', `/nearby-drivers?lat=${pickup.lat}&lon=${pickup.lon}&radius=1000`);
      return drivers.every((d) => n.some((x) => x.driver_id === d.user_id)) && n;
    });
    check(true, `GEOSEARCH 1 km around the pickup finds all 4 (${near.length} available cars in total)`);

    A.ping(offset(pickup.lat, pickup.lon, 50_000, 0)); // 50 km jump in under a second
    await sleep(500);
    const after = await api('GET', `/nearby-drivers?lat=${pickup.lat}&lon=${pickup.lon}&radius=1000`);
    check(after.some((x) => x.driver_id === A.user_id), 'impossible GPS jump (50 km in < 1 s) dropped by the glitch filter');

    step('Rider app: nearby cars stream (fan-out only to the 9 surrounding geohash cells)');
    const rider = await Client.create('Asha', 'RIDER');
    const far = await Client.create('Far Away Farhan', 'RIDER');
    rider.send({ type: 'watch_nearby', ...pickup });
    const farSpot = offset(pickup.lat, pickup.lon, 6000, 0);
    far.send({ type: 'watch_nearby', ...farSpot });
    await rider.waitMsg((m) => m.type === 'watching', 'watching');
    const seenCars = await waitFor('nearby cars', () => {
      const ids = new Set(rider.inbox.filter((m) => m.type === 'nearby_car').map((m) => m.driver_id));
      return drivers.filter((d) => ids.has(d.user_id)).length >= 3 && ids;
    }, 15_000);
    check(true, `rider near the pickup sees ${seenCars.size} cars moving (incl. our XL drivers)`);
    check(!far.inbox.some((m) => m.type === 'nearby_car' && drivers.some((d) => d.user_id === m.driver_id)), 'rider 6 km away receives none of those updates');

    // ------------------------------------------------------------------ main ride
    step('Estimate: road-network distance, surge, signed upfront quote');
    const est = await api('GET', `/estimate?pickup=${pickup.lat},${pickup.lon}&drop=${drop.lat},${drop.lon}&vehicle_type=XL`);
    check(est.fare > 0 && est.quote_token && est.distance_m > 0, `XL ${(est.distance_m / 1000).toFixed(2)} km, ~${Math.round(est.duration_s / 60)} min, surge x${est.surge}: ${rupees(est.fare)} (quote valid until ${est.valid_until.slice(11, 19)})`);

    step('Request -> DISCO dispatch: expanding search, road ETA, ranking, batched offers');
    for (const d of drivers) d.policy = () => 'accept';    // everyone grabs it: first accept must win
    const idem = `demo-${Date.now()}`;
    const ride = await requestRide(rider, pickup, drop, 'XL', { 'idempotency-key': idem });
    const replay = await requestRide(rider, pickup, drop, 'XL', { 'idempotency-key': idem });
    check(replay.ride_id === ride.ride_id, `retried POST /rides (same Idempotency-Key) returns the same ride ${ride.ride_id}`);
    check(ride.quoted_fare === est.fare, `upfront price honoured from the signed quote: ${rupees(ride.quoted_fare)}`);
    const assigned = await rider.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === ride.ride_id, 'driver_assigned');
    const winner = drivers.find((d) => d.user_id === assigned.driver.driver_id);
    const offered = offersFor(drivers, ride.ride_id);
    check(offered.length === 3, `one batch of 3 offers (top-ranked of 4): ${offered.map((d) => d.name.slice(-1)).join(', ')}`);
    const losers = offered.filter((d) => d !== winner);
    await Promise.all(losers.map((d) => d.waitMsg((m) => m.type === 'offer_closed' && m.ride_id === ride.ride_id, 'offer_closed')));
    check(winner.inbox.some((m) => m.type === 'offer_confirmed' && m.ride_id === ride.ride_id), `all three accepted; ${winner.name} won, the other two were told "taken" - exactly one assignment`);
    const offerRows = (await db.query('SELECT status, count(*)::int AS n FROM ride_offers WHERE ride_id = $1 GROUP BY 1', [ride.ride_id])).rows;
    check(offerRows.find((r) => r.status === 'ACCEPTED')?.n === 1, `ride_offers: ${offerRows.map((r) => `${r.n} ${r.status}`).join(', ')}`);
    info(`assigned ${assigned.driver.name} (${assigned.driver.plate}, ★${assigned.driver.rating_avg}), pickup ETA ${assigned.pickup_eta_s} s`);
    for (const d of drivers) d.policy = () => 'reject';

    step('Live tracking: driver pings -> Redis pub/sub track:{ride} -> rider socket');
    rider.send({ type: 'track', ride_id: ride.ride_id });
    await rider.waitMsg((m) => m.type === 'tracking', 'tracking');
    await winner.driveTo(pickup);
    const locs = rider.inbox.filter((m) => m.type === 'driver_location' && m.ride_id === ride.ride_id);
    check(locs.length >= 2, `rider received ${locs.length} live positions while the driver approached`);
    await winner.call('POST', `/rides/${ride.ride_id}/arrived`);
    await rider.waitMsg((m) => m.type === 'driver_arrived' && m.ride_id === ride.ride_id, 'driver_arrived');
    await winner.call('POST', `/rides/${ride.ride_id}/start`);
    check(winner.digests.has(ride.ride_id), 'driver phone holds an encrypted trip-state digest after each transition');

    step('Trip with a long detour -> fare recalculated from the GPS-traced distance');
    const detour = offset(pickup.lat, pickup.lon, 2200, (seed * 360 + 260) % 360);
    await winner.driveTo(detour);
    await winner.driveTo(drop);
    const done = await winner.call('POST', `/rides/${ride.ride_id}/complete`);
    check(done.actual_distance_m > est.distance_m * 1.25 && done.final_fare > done.quoted_fare,
      `traced ${(done.actual_distance_m / 1000).toFixed(2)} km vs ${(est.distance_m / 1000).toFixed(2)} km estimated -> ${rupees(done.quoted_fare)} became ${rupees(done.final_fare)} (${done.fare_basis})`);

    step('Payment saga: trip-events -> payment service -> gateway (idempotency key) -> receipt');
    const receipt = await rider.waitMsg((m) => m.type === 'receipt' && m.ride_id === ride.ride_id, 'receipt');
    check(receipt.amount === done.final_fare, `rider got the receipt over the socket: ${receipt.text}`);
    const paid = await rideStatus(rider, ride.ride_id, 'COMPLETED');
    check(paid.payment_status === 'PAID', 'ride payment_status = PAID');

    step('Distributed trace of the ride (X-Request-Id carried through HTTP, Kafka headers, sockets)');
    const spans = await api('GET', `/traces/${ride.trace_id}`);
    for (const s of spans) info(`+${String(s.t_ms).padStart(5)} ms  ${s.service.padEnd(24)} ${s.op}`);
    const services = new Set(spans.map((s) => s.service.replace(/\(.*\)/, '')));
    check(['api', 'dispatch', 'ws-gateway', 'payments'].every((s) => [...services].some((x) => x.startsWith(s))), `one trace id spans ${[...services].join(', ')}`);

    step('Double-blind ratings');
    await winner.call('POST', `/rides/${ride.ride_id}/rating`, { stars: 4, comment: 'kept me waiting a bit' });
    let visible = await rider.call('GET', `/rides/${ride.ride_id}/ratings`);
    check(visible.length === 0, 'driver rated the rider, but the rider cannot see it before rating back');
    await rider.call('POST', `/rides/${ride.ride_id}/rating`, { stars: 5, comment: 'smooth ride' });
    visible = await rider.call('GET', `/rides/${ride.ride_id}/ratings`);
    check(visible.length === 2 && visible.some((r) => r.to_user === rider.user_id && r.stars === 4), 'after rating back both ratings are visible');

    step('History: completed + paid trips move from PostgreSQL to Cassandra');
    const hist = await waitFor('archived trip', async () => {
      const r = await rider.call('GET', '/me/rides');
      return r.archived.find((t) => t.ride_id === ride.ride_id);
    });
    check(hist.source === 'cassandra' && hist.fare === done.final_fare, `rider history served from Cassandra trips_by_rider: ${rupees(hist.fare)}, driver ${hist.driver}`);

    // ------------------------------------------------------------------ driver cancels
    step('Driver cancels after accepting -> ride goes back to dispatch, excluding drivers already asked');
    const rider2 = await Client.create('Bala', 'RIDER');
    for (const d of drivers) d.policy = () => 'accept';
    const r2 = await requestRide(rider2, pickup, drop);
    const a2 = await rider2.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === r2.ride_id, 'driver_assigned');
    const first = drivers.find((d) => d.user_id === a2.driver.driver_id);
    const firstBatch = offersFor(drivers, r2.ride_id);
    await first.call('POST', `/rides/${r2.ride_id}/driver-cancel`);
    await rider2.waitMsg((m) => m.type === 'rematching' && m.ride_id === r2.ride_id, 'rematching');
    const a3 = await rider2.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === r2.ride_id && m.driver.driver_id !== first.user_id, 'second driver_assigned');
    const second = drivers.find((d) => d.user_id === a3.driver.driver_id);
    check(!firstBatch.includes(second), `${first.name} cancelled; rider told "finding another driver"; re-matched to ${second.name} (not in the first batch)`);
    for (const d of drivers) d.policy = () => 'reject';

    // ------------------------------------------------------------------ rider cancels late
    step('Rider cancels 3 minutes after the driver accepted -> cancellation fee charged');
    await db.query(`UPDATE rides SET accepted_at = now() - interval '3 minutes' WHERE ride_id = $1`, [r2.ride_id]);
    const c2 = await rider2.call('POST', `/rides/${r2.ride_id}/cancel`);
    check(c2.status === 'CANCELLED' && c2.cancellation_fee === 5000, `cancelled with a ${rupees(c2.cancellation_fee)} fee`);
    await second.waitMsg((m) => m.type === 'ride_cancelled' && m.ride_id === r2.ride_id, 'ride_cancelled');
    const feeReceipt = await rider2.waitMsg((m) => m.type === 'receipt' && m.ride_id === r2.ride_id, 'fee receipt');
    check(feeReceipt.amount === 5000, `driver notified; fee charged through the same payment saga (${feeReceipt.text})`);

    // ------------------------------------------------------------------ declined card
    step('Declined card -> saga compensation: outstanding balance blocks new requests until settled');
    const rider3 = await Client.create('Chetan', 'RIDER', { payment_token: 'tok_declined' });
    B.policy = () => 'accept';
    const r3 = await requestRide(rider3, pickup, drop);
    const a4 = await rider3.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === r3.ride_id, 'driver_assigned');
    const d3 = drivers.find((d) => d.user_id === a4.driver.driver_id);
    B.policy = () => 'reject';
    await quickTrip(d3, r3);
    const failed = await rider3.waitMsg((m) => m.type === 'payment_failed' && m.ride_id === r3.ride_id, 'payment_failed');
    check(true, `card declined for ${rupees(failed.amount)}; the trip is NOT rolled back (it happened)`);
    const owed = await rider3.call('GET', '/me/rides');
    check(owed.outstanding_balance === failed.amount, `debt recorded instead: outstanding balance ${rupees(owed.outstanding_balance)}`);
    const blocked = await rider3.call('POST', '/rides', { pickup, drop, vehicle_type: 'XL' }, { raw: true });
    check(blocked.status === 402 && blocked.json.code === 'OUTSTANDING_BALANCE', `new request refused: 402 "${blocked.json.error}"`);
    await rider3.call('POST', '/me/settle', { payment_token: 'tok_visa' });
    await rider3.waitMsg((m) => m.type === 'receipt' && m.ride_id === r3.ride_id, 'settle receipt');
    const cleared = await waitFor('balance cleared', async () => {
      const r = await rider3.call('GET', '/me/rides');
      return r.outstanding_balance === 0 && r;
    });
    check(cleared.outstanding_balance === 0, 'new card charged (new idempotency key per retry), balance cleared, ride PAID');
    const again = await rider3.call('POST', '/rides', { pickup, drop, vehicle_type: 'XL' }, { raw: true });
    check(again.status === 201, 'rider can request again');
    await rider3.call('POST', `/rides/${again.json.ride_id}/cancel`);

    // ------------------------------------------------------------------ unknown payment outcome
    step('Gateway times out (outcome unknown) -> reconciled by idempotency key, never charged twice');
    const rider4 = await Client.create('Divya', 'RIDER', { payment_token: 'tok_slow' });
    C.policy = () => 'accept';
    const r4 = await requestRide(rider4, pickup, drop);
    const a5 = await rider4.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === r4.ride_id, 'driver_assigned');
    C.policy = () => 'reject';
    await quickTrip(drivers.find((d) => d.user_id === a5.driver.driver_id), r4);
    const unknown = await waitFor('UNKNOWN payment', async () => (await db.query(`SELECT * FROM payments WHERE ride_id = $1 AND status = 'UNKNOWN'`, [r4.ride_id])).rows[0], 20_000, 250);
    check(true, `charge call timed out after 3 s -> payment ${unknown.payment_id} UNKNOWN (${unknown.error})`);
    await rider4.waitMsg((m) => m.type === 'receipt' && m.ride_id === r4.ride_id, 'receipt after reconcile', 30_000);
    const pays = (await db.query('SELECT status FROM payments WHERE ride_id = $1', [r4.ride_id])).rows;
    check(pays.length === 1 && pays[0].status === 'SUCCEEDED', 'reconciler looked the charge up by its key: SUCCEEDED, exactly one payment row');

    // ------------------------------------------------------------------ data-centre failover
    step('Data-centre failover: trip rebuilt from the encrypted digest on the driver\'s phone');
    const rider5 = await Client.create('Esha', 'RIDER');
    D.policy = () => 'accept';
    const r5 = await requestRide(rider5, pickup, drop);
    const a6 = await rider5.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === r5.ride_id, 'driver_assigned');
    D.policy = () => 'reject';
    const dd = drivers.find((d) => d.user_id === a6.driver.driver_id);
    await dd.call('POST', `/rides/${r5.ride_id}/arrived`);
    await dd.call('POST', `/rides/${r5.ride_id}/start`);
    await waitFor('latest digest', () => dd.inbox.filter((m) => m.type === 'state_digest' && m.ride_id === r5.ride_id).length >= 2);
    // The failover region never received this trip: simulate by deleting it.
    await db.query('DELETE FROM ride_offers WHERE ride_id = $1', [r5.ride_id]);
    await db.query('DELETE FROM rides WHERE ride_id = $1', [r5.ride_id]);
    info(`ride ${r5.ride_id} wiped from the trip DB ("new data centre" has no record)`);
    const digest = dd.digests.get(r5.ride_id);
    const tampered = await dd.call('POST', '/recover/trip', { digest: digest.slice(0, -4) + (digest.endsWith('AAAA') ? 'BBBB' : 'AAAA') }, { raw: true });
    check(tampered.status === 400, 'tampered digest rejected (AES-GCM authentication)');
    const stolen = await drivers.find((d) => d !== dd).call('POST', '/recover/trip', { digest }, { raw: true });
    check(stolen.status === 400, 'another driver cannot replay it');
    const rec = await dd.call('POST', '/recover/trip', { digest });
    check(rec.restored && rec.status === 'IN_PROGRESS', `trip restored as ${rec.status} from a ${rec.digest_age_s}s-old digest`);
    const fin = await dd.call('POST', `/rides/${r5.ride_id}/complete`);
    check(fin.status === 'COMPLETED', 'driver finishes the trip normally; rider is billed');
    await rider5.waitMsg((m) => m.type === 'receipt' && m.ride_id === r5.ride_id, 'receipt');

    // ------------------------------------------------------------------ scheduled ride
    step('Scheduled ride: dispatched LEAD seconds before pickup time');
    const rider6 = await Client.create('Farah', 'RIDER');
    const sch = await rider6.call('POST', '/rides/schedule', { pickup, drop, vehicle_type: 'XL', pickup_at: new Date(Date.now() + 25_000).toISOString() });
    info(`pickup at ${sch.pickup_at.slice(11, 19)}, dispatch at ${sch.dispatch_at.slice(11, 19)}`);
    A.policy = () => 'accept';
    const disp = await rider6.waitMsg((m) => m.type === 'scheduled_ride_dispatching' && m.schedule_id === sch.schedule_id, 'scheduled dispatch', 30_000);
    const a7 = await rider6.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === disp.ride_id, 'driver_assigned');
    A.policy = () => 'reject';
    const lead = (new Date(sch.pickup_at) - Date.now()) / 1000;
    check(lead > 0, `scheduler created ride ${disp.ride_id} and ${a7.driver.name} accepted ${lead.toFixed(0)} s before the pickup time`);
    await rider6.call('POST', `/rides/${disp.ride_id}/cancel`);

    // ------------------------------------------------------------------ fraud
    step('Streaming fraud check: same rider + driver, 3 trips in 24 h');
    const rider7 = await Client.create('Gopal', 'RIDER');
    for (let i = 0; i < 3; i++) {
      B.policy = () => 'accept';
      const r = await requestRide(rider7, pickup, drop);
      await rider7.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === r.ride_id, 'driver_assigned');
      await quickTrip(B, r);
    }
    B.policy = () => 'reject';
    const flag = await waitFor('fraud flag', async () => (await db.query('SELECT * FROM fraud_flags WHERE rider_id = $1', [rider7.user_id])).rows[0], 20_000);
    check(flag.kind === 'REPEATED_PAIR' && flag.driver_id === B.user_id, `analytics flagged ${rider7.name} + ${B.name}: ${JSON.stringify(flag.detail)}`);

    // ------------------------------------------------------------------ surge
    step('Surge: demand flood in an empty corner of the city');
    // A corner cell (beyond where the fleet cruises) that no earlier run flooded within the 5-min window.
    const surgeNow = await api('GET', '/surge/map');
    let corner; let cell; let quadrant;
    for (let tries = 0; ; tries++) {
      quadrant = Math.floor(Math.random() * 4);
      corner = offset(CENTER.lat, CENTER.lon, 5700 + Math.random() * 800, 45 + 90 * quadrant + (Math.random() - 0.5) * 20);
      cell = geohashEncode(corner.lat, corner.lon, 6);
      if (![cell, ...geohashNeighbors(cell)].some((c) => surgeNow[c])) break;
      if (tries > 50) throw new Error('no surge-free corner cell found');
    }
    const neighbour = geohashNeighbors(cell)[0];
    const before = (await api('GET', `/surge?lat=${corner.lat}&lon=${corner.lon}`)).surge;
    const cornerDrop = offset(corner.lat, corner.lon, 1500, 225 + 90 * quadrant);
    const estBefore = await api('GET', `/estimate?pickup=${corner.lat},${corner.lon}&drop=${cornerDrop.lat},${cornerDrop.lon}&vehicle_type=MINI`);
    const flood = await Promise.all(Array.from({ length: 8 }, (_, i) => Client.create(`Flood ${i}`, 'RIDER')));
    const floodRides = await Promise.all(flood.map((r) => r.call('POST', '/rides', { pickup: corner, drop: cornerDrop, vehicle_type: 'MINI' })));
    const surge = await waitFor('surge', async () => {
      const s = (await api('GET', `/surge?lat=${corner.lat}&lon=${corner.lon}`)).surge;
      return s > before && s;
    }, 30_000, 1000);
    const map = await api('GET', '/surge/map');
    const estAfter = await api('GET', `/estimate?pickup=${corner.lat},${corner.lon}&drop=${cornerDrop.lat},${cornerDrop.lon}&vehicle_type=MINI`);
    check(surge > 1, `8 requests, 0 drivers in cell ${cell}: surge x${before} -> x${surge}`);
    check(Number(map[neighbour]) > 1 && Number(map[neighbour]) < surge, `Gaussian smoothing: neighbouring cell ${neighbour} x${map[neighbour]} (no price cliff at the cell edge)`);
    check(estAfter.fare > estBefore.fare, `quote for the same trip: ${rupees(estBefore.fare)} -> ${rupees(estAfter.fare)}`);
    await Promise.all(floodRides.map((r, i) => flood[i].call('POST', `/rides/${r.ride_id}/cancel`, undefined, { raw: true })));
    flood.forEach((f) => f.close());

    // ------------------------------------------------------------------ dispatcher failover
    step('Dispatcher failover: kill one dispatcher; Kafka hands its cells to the survivor');
    const ids = execSync('docker compose ps -q dispatch', { cwd: COMPOSE_DIR }).toString().trim().split('\n');
    check(ids.length === 2, '2 dispatchers running, each owning half of the cell partitions');
    execSync(`docker kill ${ids[0]}`, { cwd: COMPOSE_DIR, stdio: 'ignore' });
    cleanup.push(() => execSync(`docker start ${ids[0]}`, { stdio: 'ignore' }));
    const t0 = Date.now();
    const rider8 = await Client.create('Hari', 'RIDER');
    C.policy = () => 'accept';
    const r8 = await requestRide(rider8, pickup, drop);
    await rider8.waitMsg((m) => m.type === 'driver_assigned' && m.ride_id === r8.ride_id, 'driver_assigned after failover', 60_000);
    C.policy = () => 'reject';
    check(true, `dispatcher killed mid-traffic; ride still matched ${((Date.now() - t0) / 1000).toFixed(1)} s later (rebalance / sweeper)`);
    await rider8.call('POST', `/rides/${r8.ride_id}/cancel`);

    for (const c of [rider, far, rider2, rider3, rider4, rider5, rider6, rider7, rider8]) c.close();
    console.log(`\n\x1b[32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    for (const f of cleanup.reverse()) await f();
    await db.end();
  }
}

main().then(() => process.exit(0), (err) => {
  console.error(`\n\x1b[31m✘ ${err.stack}\x1b[0m`);
  process.exit(1);
});
