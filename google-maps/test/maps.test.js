import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  coveringCells, decodePolyline, encodePolyline, geohashBounds, geohashEncode, geohashNeighbors, haversine, lat2y, lon2x, offset,
} from '../src/shared/geo.js';
import { RoadGraph } from '../src/shared/graph.js';
import { CENTER, generateCity } from '../src/shared/cityGen.js';

test('geohash: the doc example and prefix property', () => {
  assert.equal(geohashEncode(12.9716, 77.5946, 6), 'tdr1v9'); // Bengaluru (cross-checked with an independent implementation; the doc's "tdr5ru" is illustrative)
  assert.ok(geohashEncode(12.9716, 77.5946, 9).startsWith(geohashEncode(12.9716, 77.5946, 5)));
  const b = geohashBounds('tdr1v9');
  assert.ok(b.latLo <= 12.9716 && 12.9716 <= b.latHi && b.lonLo <= 77.5946 && 77.5946 <= b.lonHi);
  const n = geohashNeighbors('tdr1v9');
  assert.equal(n.length, 8);
  assert.equal(new Set(n).size, 8);
  assert.ok(!n.includes('tdr1v9'));
});

test('near-me covering cells never miss a point (vs brute force), incl. points across cell edges', () => {
  let seed = 9;
  const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  for (let t = 0; t < 500; t++) {
    const lat = 12.9 + rnd() * 0.15; const lon = 77.5 + rnd() * 0.15;
    const radius = 100 + rnd() * 3000;
    const { precision, cells } = coveringCells(lat, lon, radius);
    for (let k = 0; k < 20; k++) {
      const p = offset(lat, lon, rnd() * radius * 0.999, rnd() * 360);
      const gh = geohashEncode(p.lat, p.lon, precision);
      assert.ok(cells.includes(gh), `point ${haversine(lat, lon, p.lat, p.lon).toFixed(0)} m away not covered (r=${radius.toFixed(0)}, p=${precision})`);
    }
  }
});

test('polyline encoding round-trips (Google algorithm)', () => {
  const pts = [[38.5, -120.2], [40.7, -120.95], [43.252, -126.453]];
  assert.equal(encodePolyline(pts), '_p~iF~ps|U_ulLnnqC_mqNvxq`@');
  assert.deepEqual(decodePolyline(encodePolyline(pts)), pts);
});

test('tile math', () => {
  assert.equal(Math.floor(lon2x(77.5946, 14)), 11723);
  assert.equal(Math.floor(lat2y(12.9716, 14)), 7596); // cross-checked independently
});

// ---- routing on a tiny graph ----
//   1 --(100, 30)-- 2 --(100, 30)-- 3          short but slow
//   |                               |
//   +---(150, 90 km/h)-- 4 --(150, 90)-+      longer but fast
const tiny = new RoadGraph(
  [{ node_id: 1, lat: 0, lon: 0 }, { node_id: 2, lat: 0, lon: 0.0009 }, { node_id: 3, lat: 0, lon: 0.0018 }, { node_id: 4, lat: -0.0007, lon: 0.0009 }],
  [
    { edge_id: 1, from_node: 1, to_node: 2, length_m: 100, speed_kmh: 30, road_class: 'residential', name: 'A' },
    { edge_id: 2, from_node: 2, to_node: 3, length_m: 100, speed_kmh: 30, road_class: 'residential', name: 'A' },
    { edge_id: 3, from_node: 1, to_node: 4, length_m: 150, speed_kmh: 90, road_class: 'boulevard', name: 'B' },
    { edge_id: 4, from_node: 4, to_node: 3, length_m: 150, speed_kmh: 90, road_class: 'boulevard', name: 'B' },
  ]);

test('shortest vs fastest, one-way, traffic-aware', () => {
  const ids = (r) => r.edges.map((e) => tiny.edges[e].edge_id);
  assert.deepEqual(ids(tiny.route(0, 2, { mode: 'shortest' })), [1, 2]);
  assert.deepEqual(ids(tiny.route(0, 2, { mode: 'fastest' })), [3, 4]);
  assert.equal(tiny.route(2, 0, { mode: 'fastest' }), null, 'one-way edges: no way back');
  const jam = (ei) => (tiny.edges[ei].name === 'B' ? 5 : tiny.edges[ei].speed_kmh);
  assert.deepEqual(ids(tiny.route(0, 2, { mode: 'fastest', speedKmh: jam })), [1, 2], 'jam on B -> take A');
});

test('generated city: strongly connected; A* == Dijkstra cost with far fewer nodes explored', () => {
  const city = generateCity(42);
  const g = new RoadGraph(city.nodes, city.edges);
  assert.ok(city.nodes.length > 1500 && city.edges.length > 5000, `${city.nodes.length} nodes, ${city.edges.length} edges`);
  const c = g.nearestNode(CENTER.lat, CENTER.lon).index;
  let seed = 5;
  const rnd = (n) => (seed = (seed * 16807) % 2147483647) % n;
  let astarExplored = 0; let dijkstraExplored = 0;
  for (let i = 0; i < 40; i++) {
    const a = rnd(city.nodes.length); const b = rnd(city.nodes.length);
    const x = g.route(a, b, { mode: 'fastest', algorithm: 'astar' });
    const y = g.route(a, b, { mode: 'fastest', algorithm: 'dijkstra' });
    assert.ok(x && y, 'every pair reachable (strongly connected)');
    assert.ok(Math.abs(x.cost - y.cost) < 1e-6, 'A* is optimal');
    astarExplored += x.explored;
    dijkstraExplored += y.explored;
    assert.ok(g.route(c, a) && g.route(a, c));
  }
  assert.ok(astarExplored < dijkstraExplored * 0.7, `A* explored ${astarExplored} vs Dijkstra ${dijkstraExplored}`);
});

test('map matching picks the road matching the heading', () => {
  const city = generateCity(42);
  const g = new RoadGraph(city.nodes, city.edges);
  const mg = city.edges.find((e) => e.name === 'MG Road');
  const a = city.nodes.find((n) => n.node_id === mg.from_node);
  const b = city.nodes.find((n) => n.node_id === mg.to_node);
  const mid = { lat: (a.lat + b.lat) / 2 + 0.00003, lon: (a.lon + b.lon) / 2 };
  const fwd = g.matchEdge(mid.lat, mid.lon, g.edgeBearing(g.edgeById.get(mg.edge_id)));
  assert.equal(g.edges[fwd.edge].name, 'MG Road');
  assert.equal(g.edges[fwd.edge].from_node, mg.from_node, 'same direction as travel');
  const rev = g.matchEdge(mid.lat, mid.lon, (g.edgeBearing(g.edgeById.get(mg.edge_id)) + 180) % 360);
  assert.equal(g.edges[rev.edge].from_node, mg.to_node, 'opposite carriageway');
});
