// End-to-end scenario through the gateway. Every step asserts; exits non-zero on failure.
//   GATEWAY=http://localhost:8088 PG=postgres://maps:maps@localhost:5432/maps node scripts/demo.js
// (PG is used only to brute-force-check near-me results; docker compose to read the tile render counter.)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import pg from 'pg';
import WebSocket from 'ws';
import { decodePolyline, geohashBounds, geohashEncode, haversine, offset } from '../src/shared/geo.js';

const G = process.env.GATEWAY ?? 'http://localhost:8088';
const WS = G.replace(/^http/, 'ws');
const PG = process.env.PG ?? 'postgres://maps:maps@localhost:5432/maps';
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const get = async (p) => {
  const r = await fetch(`${G}${p}`);
  if (!r.ok) throw new Error(`${p} -> ${r.status} ${await r.text()}`);
  return r.json();
};
const post = async (p, body) => (await fetch(`${G}${p}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) })).json();
const route = (a, b, q = '') => get(`/route?from=${a.lat},${a.lon}&to=${b.lat},${b.lon}${q}`);
async function waitFor(what, fn, ms = 60_000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`);
    await sleep(1000);
  }
}
const fmt = (s) => `${Math.floor(s / 60)} min ${s % 60} s`;

async function main() {
  const db = new pg.Client({ connectionString: PG });
  await db.connect();
  await post('/sim/jam', { on: false });
  // A previous run's jam must have cleared from the live traffic data before we start.
  const jamSet = new Set((await get('/sim/status')).mg_road.jam_edge_ids);
  await waitFor('MG Road traffic back to normal', async () => (await get('/traffic/segments?road=MG%20Road')).segments
    .filter((x) => jamSet.has(x.edge_id) && ['heavy', 'moderate'].includes(x.congestion)).length === 0, 240_000);

  step('"Near me": geohash cells -> prefix scan -> exact distance (checked against brute force)');
  const brute = async (lat, lon, radius, category) => (await db.query(
    `SELECT place_id FROM places WHERE category = $4 AND
       2 * 6371000 * asin(sqrt(power(sin(radians(lat - $1) / 2), 2) + cos(radians($1)) * cos(radians(lat)) * power(sin(radians(lon - $2) / 2), 2))) <= $3`,
    [lat, lon, radius, category])).rows.map((r) => r.place_id).sort((a, b) => a - b);
  const total = (await db.query('SELECT count(*)::int AS n FROM places')).rows[0].n;
  const n1 = await get('/places/nearby?lat=12.9716&lon=77.5946&radius=800&category=cafe&limit=100');
  assert.deepEqual(n1.results.map((p) => p.place_id).sort((a, b) => a - b), await brute(12.9716, 77.5946, 800, 'cafe'));
  assert.ok(n1.results.every((p, i, a) => p.distance_m <= 800 && (i === 0 || a[i - 1].distance_m <= p.distance_m)));
  ok(`${n1.results.length} cafes within 800 m, nearest "${n1.results[0].name}" ${n1.results[0].distance_m} m — identical to a full-table scan`);
  ok(`index: geohash precision ${n1.index.geohash_precision}, ${n1.index.cells.length} cells, ${n1.index.candidates_scanned} candidates scanned of ${total} places`);
  // A point exactly on a cell edge: the nearest places lie in the NEIGHBOUR cell.
  const cell = geohashBounds(geohashEncode(12.9716, 77.5946, 6));
  const edge = { lat: cell.latHi, lon: (cell.lonLo + cell.lonHi) / 2 };
  const n2 = await get(`/places/nearby?lat=${edge.lat}&lon=${edge.lon}&radius=300&category=restaurant&limit=100`);
  assert.deepEqual(n2.results.map((p) => p.place_id).sort((a, b) => a - b), await brute(edge.lat, edge.lon, 300, 'restaurant'));
  const otherCell = n2.results.filter((p) => !geohashEncode(p.lat, p.lon, 6).startsWith(geohashEncode(edge.lat - 1e-7, edge.lon, 6))).length;
  ok(`query point on a geohash cell boundary: ${n2.results.length} restaurants found, ${otherCell} of them across the edge in the neighbour cell (none missed)`);
  const n3 = await get('/places/nearby?lat=12.9716&lon=77.5946&radius=800&category=cafe&limit=100');
  assert.equal(n3.cache, 'hit');
  const top = await get('/places/nearby?lat=12.9716&lon=77.5946&radius=2000&category=restaurant&sort=rating&limit=3');
  ok(`repeat query = Redis cache ${n3.cache}; top-rated restaurants within 2 km: ${top.results.map((p) => `${p.name} ${p.rating}★`).join(', ')}`);

  step('Routing: A* vs Dijkstra, shortest vs fastest, turn-by-turn');
  const sim = await get('/sim/status');
  const west = sim.mg_road.west_end;
  const a = offset(12.9716, 77.5946, 3200, 225);
  const b = offset(12.9716, 77.5946, 3600, 40);
  const astar = await route(a, b, '&algorithm=astar&traffic=false');
  const dijk = await route(a, b, '&algorithm=dijkstra&traffic=false');
  assert.equal(astar.duration_s, dijk.duration_s);
  assert.ok(astar.nodes_explored < dijk.nodes_explored);
  ok(`same optimal ETA ${fmt(astar.duration_s)}; A* explored ${astar.nodes_explored} nodes vs Dijkstra ${dijk.nodes_explored} (h = straight-line distance / max speed)`);
  const fastest = await route(a, b, '&mode=fastest&traffic=false');
  const shortest = await route(a, b, '&mode=shortest&traffic=false');
  assert.ok(shortest.distance_m <= fastest.distance_m && fastest.duration_s <= shortest.duration_s);
  ok(`fastest: ${(fastest.distance_m / 1000).toFixed(2)} km in ${fmt(fastest.duration_s)} via ${fastest.roads.filter((r) => !r.includes('Cross') && !r.includes('Main')).join(', ') || fastest.roads[0]}`);
  ok(`shortest: ${(shortest.distance_m / 1000).toFixed(2)} km in ${fmt(shortest.duration_s)} (residential streets)`);
  ok(`directions: ${fastest.steps.slice(0, 4).map((s) => s.instruction).join(' → ')} → … (${fastest.steps.length} steps)`);
  const oneway = (await db.query(
    `SELECT e.* FROM road_edges e WHERE e.road_class = 'residential'
       AND NOT EXISTS (SELECT 1 FROM road_edges r WHERE r.from_node = e.to_node AND r.to_node = e.from_node) LIMIT 1`)).rows[0];
  const nodeOf = async (id) => (await db.query('SELECT lat, lon FROM road_nodes WHERE node_id = $1', [id])).rows[0];
  const [u, v] = [await nodeOf(oneway.from_node), await nodeOf(oneway.to_node)];
  const with1 = await route(u, v, '&mode=shortest&traffic=false');
  const against = await route(v, u, '&mode=shortest&traffic=false');
  assert.equal(with1.distance_m, oneway.length_m);
  assert.ok(against.distance_m > oneway.length_m * 2);
  ok(`one-way "${oneway.name}": with the flow ${with1.distance_m} m, against it ${against.distance_m} m (must go around the block)`);

  step('Live traffic: GPS probes -> map matching -> segment speeds -> traffic-aware routes');
  const status = await get('/location/nearby?lat=' + west.lat + '&lon=' + west.lon + '&radius=600');
  ok(`${sim.vehicles} simulated vehicles report GPS every second; ${status.length} are within 600 m of MG Road's west end right now (Redis GEOSEARCH)`);
  const jamIds = new Set(sim.mg_road.jam_edge_ids);
  // Start/end ON MG Road just outside the stretch that will jam (its ends sit on fast boulevards,
  // where the router would rightly avoid MG Road even without traffic).
  const mgFrom = sim.mg_road.intersections[11];
  const mgTo = sim.mg_road.intersections[29];
  const before = await route(mgFrom, mgTo);
  const usedJam = before.edge_ids.filter((id) => jamIds.has(id)).length;
  assert.ok(before.roads.includes('MG Road') && usedJam > 5);
  ok(`free-flowing: a 4.5 km trip along MG Road takes ${fmt(before.duration_s)} on MG Road (${usedJam} of the route's segments are in the soon-to-be-jammed stretch)`);

  // A driver starts navigating along MG Road BEFORE the jam.
  const nav = new WebSocket(`${WS}/navigate`);
  const inbox = [];
  nav.on('message', (d) => inbox.push(JSON.parse(d)));
  await new Promise((r) => nav.once('open', r));
  nav.send(JSON.stringify({ type: 'start', from: mgFrom, to: mgTo }));
  const navRoute = await waitFor('nav route', () => inbox.find((m) => m.type === 'route'), 10_000);
  assert.ok(navRoute.route.roads.includes('MG Road'));
  ok('a driver starts turn-by-turn navigation on that route (WebSocket)');

  await post('/sim/jam', { on: true });
  ok('🚧 accident: vehicles on the middle of MG Road now crawl at 8 km/h');
  const t0 = Date.now();
  const seg = await waitFor('jam detected', async () => {
    const s = await get('/traffic/segments?road=MG%20Road');
    const heavy = s.segments.filter((x) => jamIds.has(x.edge_id) && x.congestion === 'heavy').length;
    return heavy >= 16 && { s, heavy };
  }, 90_000);
  ok(`traffic processor detected it in ${Math.round((Date.now() - t0) / 1000)} s: ${seg.heavy} jammed segments now "heavy" (e.g. ${seg.s.segments.filter((x) => jamIds.has(x.edge_id) && x.congestion === 'heavy').slice(0, 3).map((x) => `${x.live_kmh} km/h`).join(', ')})`);
  const after = await waitFor('route avoids jam', async () => {
    const r = await route(mgFrom, mgTo);
    return r.edge_ids.filter((id) => jamIds.has(id)).length <= 2 && r;
  }, 30_000);
  ok(`new route avoids the jam: ${fmt(after.duration_s)} via ${after.roads.filter((r) => !r.includes('Cross') && !r.includes('Main')).join(' → ')} (vs ${fmt(before.duration_s)} before; ${after.traffic_delay_s} s of residual delay)`);

  // The navigating driver is still at the start: the periodic traffic re-check reroutes them.
  const rr = await waitFor('nav traffic reroute', async () => {
    nav.send(JSON.stringify({ type: 'location', lat: mgFrom.lat, lon: mgFrom.lon }));
    await sleep(500);
    return inbox.find((m) => m.type === 'rerouted');
  }, 30_000);
  assert.match(rr.reason, /traffic/);
  ok(`navigation pushed "rerouted": ${rr.reason}`);
  nav.close();
  await post('/sim/jam', { on: false });

  step('Navigation: progress, off-route rerouting, arrival');
  const from = offset(12.9716, 77.5946, 2000, 200);
  const to = offset(12.9716, 77.5946, 1500, 70);
  const ws = new WebSocket(`${WS}/navigate`);
  const msgs = [];
  ws.on('message', (d) => msgs.push(JSON.parse(d)));
  await new Promise((r) => ws.once('open', r));
  ws.send(JSON.stringify({ type: 'start', from, to }));
  const start = await waitFor('route', () => msgs.find((m) => m.type === 'route'), 10_000);
  const path = decodePolyline(start.route.polyline);
  const drive = async (pts) => {
    for (const [lat, lon] of pts) {
      ws.send(JSON.stringify({ type: 'location', lat, lon }));
      await sleep(30);
    }
    await sleep(300);
  };
  await drive(path.slice(0, Math.floor(path.length / 3)));
  const prog = msgs.filter((m) => m.type === 'progress' && m.remaining_m !== undefined);
  assert.ok(prog.length > 3 && prog.at(-1).remaining_m < prog[0].remaining_m);
  ok(`driving: remaining ${prog[0].remaining_m} m → ${prog.at(-1).remaining_m} m, ETA ${fmt(prog.at(-1).eta_s)}, on ${prog.at(-1).on_road}, next: "${prog.at(-1).next}"`);
  // Take a wrong turn: two fixes ~150 m off the route.
  const here = path[Math.floor(path.length / 3)];
  const wrong = offset(here[0], here[1], 150, 300);
  await drive([[wrong.lat, wrong.lon], [wrong.lat + 0.0002, wrong.lon]]);
  const reroute = await waitFor('reroute', () => msgs.find((m) => m.type === 'rerouted'), 10_000);
  assert.match(reroute.reason, /off route/);
  ok(`wrong turn -> "${reroute.reason}" -> new route ${(reroute.route.distance_m / 1000).toFixed(2)} km from where the driver actually is (one noisy fix alone doesn't trigger it)`);
  await drive(decodePolyline(reroute.route.polyline));
  await waitFor('arrived', () => msgs.find((m) => m.type === 'arrived'), 10_000);
  ok('followed the new route -> "arrived"');
  ws.close();

  step('GPS noise filtering (location service)');
  const dev = `demo-phone-${Date.now()}`;
  const p0 = await post('/location', { device_id: dev, lat: 12.97, lon: 77.59, ts: Date.now() - 2000, accuracy: 6 });
  const jump = await post('/location', { device_id: dev, lat: 12.99, lon: 77.59, ts: Date.now() - 1000, accuracy: 6 });
  const fuzzy = await post('/location', { device_id: dev, lat: 12.9701, lon: 77.5901, ts: Date.now(), accuracy: 120 });
  assert.equal(p0.accepted, true);
  assert.equal(jump.accepted, false);
  assert.equal(fuzzy.accepted, false);
  ok(`rejected: "${jump.reason}" and "${fuzzy.reason}"`);

  step('Map tiles behind the CDN cache');
  const tile = '/tiles/15/23446/15193.png';
  const renders = () => JSON.parse(execSync('docker compose exec -T tiles wget -qO- localhost:3000/health', { cwd: COMPOSE_DIR })).stats.rendered;
  const r0 = renders();
  const burst = await Promise.all(Array.from({ length: 30 }, () => fetch(`${G}${tile}?v=${process.pid}`)));
  const statuses = burst.map((r) => r.headers.get('x-cache-status'));
  const bytes = Buffer.from(await burst[0].arrayBuffer());
  assert.deepEqual([...bytes.subarray(0, 8)], [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  assert.equal(renders() - r0, 1);
  const again = await fetch(`${G}${tile}?v=${process.pid}`);
  assert.equal(again.headers.get('x-cache-status'), 'HIT');
  ok(`30 simultaneous requests for a cold tile -> rendered ONCE (cache lock), ${statuses.filter((s) => s === 'HIT').length} HITs; next request: ${again.headers.get('x-cache-status')} (${bytes.length}-byte PNG)`);

  step('API gateway rate limiting');
  const flood = await Promise.all(Array.from({ length: 120 }, () => fetch(`${G}/places/nearby?lat=12.97&lon=77.59&radius=300`)));
  const limited = flood.filter((r) => r.status === 429).length;
  assert.ok(limited > 0);
  ok(`120 requests at once from one client: ${flood.length - limited} served, ${limited} x 429 Too Many Requests`);

  await db.end();
  console.log(`\n  Web map: ${G}/  (click twice for a route, toggle the MG Road jam, watch the traffic layer)`);
  console.log('\n\x1b[32m\x1b[1mAll scenarios passed.\x1b[0m');
}

main().then(() => process.exit(0)).catch(async (err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.stack ?? err.message);
  await post('/sim/jam', { on: false }).catch(() => {});
  process.exit(1);
});
