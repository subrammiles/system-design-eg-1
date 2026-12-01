// Probe-vehicle simulator: the "drivers' phones" that feed the traffic pipeline.
//
//   120 vehicles on random trips + 80 commuters shuttling along MG Road (both directions).
//   Each second every vehicle advances at its road's speed (x jam factor) and reports a GPS fix
//   with ~4 m noise (and a rare multipath glitch). Fixes are batched to the location service.
//
//   POST /sim/jam {on: true|false}   crawl at 8 km/h on the middle of MG Road (an accident)
//   GET  /sim/status
import express from 'express';
import { config } from '../shared/config.js';
import { createPg, loadGraph, retry } from '../shared/clients.js';
import { offset } from '../shared/geo.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const graph = await loadGraph(pool);
let seed = 7;
const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
const gauss = () => Math.sqrt(-2 * Math.log(rand() + 1e-12)) * Math.cos(2 * Math.PI * rand());

// MG Road, west->east and east->west, as ordered edge lists.
const mg = graph.edges.map((e, i) => ({ e, i })).filter(({ e }) => e.name === 'MG Road');
const chain = (dir) => mg.filter(({ i }) => (graph.edgeBearing(i) > 45 && graph.edgeBearing(i) < 135) === (dir === 'east'))
  .sort((a, b) => (dir === 'east' ? 1 : -1) * (graph.nodes[a.e.from].lon - graph.nodes[b.e.from].lon)).map(({ i }) => i);
const MG_EAST = chain('east');
const MG_WEST = chain('west');
// The jam: the middle third of MG Road, both directions.
const jamEdges = new Set([...MG_EAST.slice(13, 27), ...MG_WEST.slice(13, 27)]);
let jam = false;

function randomTrip() {
  for (;;) {
    const a = Math.floor(rand() * graph.nodes.length); const b = Math.floor(rand() * graph.nodes.length);
    const r = a !== b && graph.route(a, b, { mode: 'fastest' });
    if (r && r.edges.length > 4) return r.edges;
  }
}

const vehicles = [];
for (let i = 0; i < 200; i++) {
  const commuter = i >= 120;
  const path = commuter ? (i % 2 ? MG_EAST : MG_WEST) : randomTrip();
  vehicles.push({ id: `veh-${i + 1}`, commuter, path, k: Math.floor(rand() * path.length), pos: 0 });
}

function advance(v, dt) {
  let move = 0;
  for (;;) {
    const e = graph.edges[v.path[v.k]];
    const kmh = jam && jamEdges.has(v.path[v.k]) ? 8 : e.speed_kmh * (0.85 + rand() * 0.15);
    move = (kmh / 3.6) * dt;
    if (v.pos + move < e.length_m) { v.pos += move; break; }
    dt -= (e.length_m - v.pos) / (kmh / 3.6);
    v.k++;
    v.pos = 0;
    if (v.k >= v.path.length) {
      v.path = v.commuter ? (v.path === MG_EAST ? MG_WEST : MG_EAST) : randomTrip();
      v.k = 0;
    }
    if (dt <= 0) break;
  }
  const e = graph.edges[v.path[v.k]];
  const a = graph.nodes[e.from]; const b = graph.nodes[e.to];
  const t = v.pos / e.length_m;
  // GPS noise ~4 m; 1 in 500 fixes is a multipath glitch hundreds of metres off.
  const noisy = offset(a.lat + (b.lat - a.lat) * t, a.lon + (b.lon - a.lon) * t, rand() < 0.002 ? 600 : Math.abs(gauss()) * 4, rand() * 360);
  return { device_id: v.id, lat: noisy.lat, lon: noisy.lon, accuracy: 5, ts: Date.now() };
}

const stats = { ticks: 0, sent: 0, accepted: 0, rejected: 0 };
setInterval(async () => {
  const points = vehicles.map((v) => advance(v, 1));
  stats.ticks++;
  try {
    const res = await fetch(`${config.locationUrl}/location/batch`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ points }) });
    const r = await res.json();
    stats.sent += points.length; stats.accepted += r.accepted; stats.rejected += r.rejected;
  } catch (err) {
    console.error('[sim] send failed', err.message);
  }
}, 1000);

const app = express();
app.use(express.json());
app.get('/sim/status', (_req, res) => res.json({ jam, jam_segments: jamEdges.size, vehicles: vehicles.length, stats,
  mg_road: {
    west_end: graph.nodes[graph.edges[MG_EAST[0]].from], east_end: graph.nodes[graph.edges[MG_EAST.at(-1)].to],
    intersections: [graph.edges[MG_EAST[0]].from, ...MG_EAST.map((i) => graph.edges[i].to)].map((n) => ({ lat: graph.nodes[n].lat, lon: graph.nodes[n].lon })), // west -> east
    jam_edge_ids: [...jamEdges].map((i) => graph.edges[i].edge_id),
  } }));
app.post('/sim/jam', (req, res) => {
  jam = Boolean(req.body?.on);
  console.log(`[sim] jam on MG Road: ${jam ? 'ON' : 'off'}`);
  res.json({ jam });
});
app.listen(config.port, () => console.log(`[sim] ${vehicles.length} vehicles; MG Road ${MG_EAST.length} segments per direction`));
