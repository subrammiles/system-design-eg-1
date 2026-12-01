// Map tile service (Web Mercator "slippy map" scheme: /tiles/{z}/{x}/{y}.png, 256 x 256).
//
//   base tiles     roads (by class) + places (zoom >= 16). Rendered lazily on first request,
//                  then served from the CDN: Cache-Control public, max-age=1 day, immutable for
//                  this map version (?v=). At scale tiles are pre-rendered for popular zooms.
//   traffic tiles  a transparent overlay coloured by live speed (green/amber/red). Changes every
//                  few seconds -> max-age=10, so the CDN still absorbs bursts.
import express from 'express';
import { config } from '../shared/config.js';
import { createPg, createRedis, loadGraph, retry, TrafficSnapshot } from '../shared/clients.js';
import { lat2y, lon2x, x2lon, y2lat } from '../shared/geo.js';
import { Canvas } from './raster.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const graph = await loadGraph(pool);
const places = (await pool.query('SELECT lat, lon, category FROM places')).rows;
const redis = createRedis();
const traffic = new TrafficSnapshot(redis, config.routing.trafficMaxAgeMs);
setInterval(() => traffic.refresh().catch(() => {}), 2000).unref();
const stats = { rendered: 0, traffic_rendered: 0 };

const STYLE = {
  boulevard: { color: [249, 178, 91], width: [2, 3, 5, 7, 10, 14] },
  arterial: { color: [252, 214, 164], width: [1, 2, 3, 5, 7, 10] },
  residential: { color: [255, 255, 255], width: [0, 1, 1, 2, 4, 6] },
};
const PLACE_COLOR = { cafe: [121, 85, 72], restaurant: [230, 81, 0], fuel: [0, 121, 107], hospital: [211, 47, 47], atm: [21, 101, 192], pharmacy: [56, 142, 60], hotel: [106, 27, 154], park: [104, 159, 56] };
const zIdx = (z) => Math.max(0, Math.min(5, z - 12)); // style table covers z12..z17+

function tileEdges(z, x, y) {
  // Roads whose bounding box touches the tile (plus a margin for line width).
  const lonLo = x2lon(x - 0.05, z); const lonHi = x2lon(x + 1.05, z);
  const latHi = y2lat(y - 0.05, z); const latLo = y2lat(y + 1.05, z);
  return graph.edges.filter((e) => {
    const a = graph.nodes[e.from]; const b = graph.nodes[e.to];
    return Math.max(a.lat, b.lat) >= latLo && Math.min(a.lat, b.lat) <= latHi && Math.max(a.lon, b.lon) >= lonLo && Math.min(a.lon, b.lon) <= lonHi;
  });
}

const px = (lat, lon, z, x, y) => [(lon2x(lon, z) - x) * 256, (lat2y(lat, z) - y) * 256];
const ORDER = { residential: 0, arterial: 1, boulevard: 2 };

function renderBase(z, x, y) {
  const c = new Canvas(256, 256, [242, 239, 233, 255]);
  const edges = tileEdges(z, x, y).sort((a, b) => ORDER[a.road_class] - ORDER[b.road_class]);
  for (const e of edges) {
    const w = STYLE[e.road_class].width[zIdx(z)];
    if (!w) continue;
    const a = graph.nodes[e.from]; const b = graph.nodes[e.to];
    c.line(...px(a.lat, a.lon, z, x, y), ...px(b.lat, b.lon, z, x, y), w, STYLE[e.road_class].color);
  }
  if (z >= 16) {
    for (const p of places) {
      const [u, v] = px(p.lat, p.lon, z, x, y);
      if (u >= -4 && v >= -4 && u < 260 && v < 260) c.dot(u, v, z >= 17 ? 4 : 3, PLACE_COLOR[p.category]);
    }
  }
  stats.rendered++;
  return c.png();
}

function renderTraffic(z, x, y) {
  const c = new Canvas(256, 256);
  for (const e of tileEdges(z, x, y)) {
    const live = traffic.speeds.get(e.edge_id);
    if (live === undefined) continue;
    const ratio = live / e.speed_kmh;
    const color = ratio < 0.4 ? [211, 47, 47, 230] : ratio < 0.7 ? [255, 160, 0, 230] : [56, 182, 72, 200];
    const a = graph.nodes[e.from]; const b = graph.nodes[e.to];
    c.line(...px(a.lat, a.lon, z, x, y), ...px(b.lat, b.lon, z, x, y), Math.max(2, zIdx(z) + 1), color);
  }
  stats.traffic_rendered++;
  return c.png();
}

const app = express();
const valid = (z, x, y) => Number.isInteger(z) && z >= 0 && z <= 19 && Number.isInteger(x) && Number.isInteger(y) && x >= 0 && y >= 0 && x < 2 ** z && y < 2 ** z;
app.get('/health', (_req, res) => res.json({ ok: true, stats }));
app.get('/tiles/:z/:x/:y.png', (req, res) => {
  const [z, x, y] = [req.params.z, req.params.x, req.params.y].map(Number);
  if (!valid(z, x, y)) return res.status(400).end();
  res.set({ 'content-type': 'image/png', 'cache-control': 'public, max-age=86400, immutable', 'x-rendered-by': 'tile-service' });
  res.send(renderBase(z, x, y));
});
app.get('/traffic-tiles/:z/:x/:y.png', (req, res) => {
  const [z, x, y] = [req.params.z, req.params.x, req.params.y].map(Number);
  if (!valid(z, x, y)) return res.status(400).end();
  res.set({ 'content-type': 'image/png', 'cache-control': 'public, max-age=10', 'x-rendered-by': 'tile-service' });
  res.send(renderTraffic(z, x, y));
});
app.listen(config.port, () => console.log(`[tiles] :${config.port}`));
