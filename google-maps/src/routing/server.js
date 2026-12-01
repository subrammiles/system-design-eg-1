// Routing + navigation service.
//
//   GET /route?from=lat,lon&to=lat,lon&mode=fastest|shortest&algorithm=astar|dijkstra&traffic=true
//       -> distance, ETA (live traffic) vs free-flow ETA, encoded polyline, turn-by-turn steps
//   GET /traffic/segments?road=MG%20Road    live speeds on a road
//   WS  /navigate                            real-time navigation: progress, off-route rerouting,
//                                            traffic rerouting, arrival
//
// The graph lives in memory; live speeds are refreshed from the traffic processor every 2 s.
// Routes are cached in Redis keyed by (from node, to node, mode, traffic version), so a cached
// route is never older than the traffic it was computed with.
import http from 'node:http';
import express from 'express';
import { WebSocketServer } from 'ws';
import { config } from '../shared/config.js';
import { createPg, createRedis, loadGraph, retry, TrafficSnapshot } from '../shared/clients.js';
import { angleDiff, encodePolyline, haversine, pointToSegment } from '../shared/geo.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const graph = await loadGraph(pool);
const redis = createRedis();
const traffic = new TrafficSnapshot(redis, config.routing.trafficMaxAgeMs);
await traffic.refresh();
setInterval(() => traffic.refresh().catch((e) => console.error('[routing] traffic', e.message)), config.routing.trafficRefreshMs).unref();

const COMPASS = ['north', 'northeast', 'east', 'southeast', 'south', 'southwest', 'west', 'northwest'];
const compass = (b) => COMPASS[Math.round(b / 45) % 8];

function parsePoint(s) {
  const [lat, lon] = String(s ?? '').split(',').map(Number);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) throw Object.assign(new Error('points must be "lat,lon"'), { status: 400 });
  return { lat, lon };
}

/** Turn a list of edge indices into a client-ready route. */
function describe(edges, { useTraffic = true } = {}) {
  let distance = 0; let duration = 0; let freeflow = 0;
  const pts = [[graph.nodes[graph.edges[edges[0]].from].lat, graph.nodes[graph.edges[edges[0]].from].lon]];
  const steps = [];
  let cur = null;
  for (const ei of edges) {
    const e = graph.edges[ei];
    const kmh = useTraffic ? traffic.speedFor(e) : e.speed_kmh;
    const t = e.length_m / (kmh / 3.6);
    distance += e.length_m;
    duration += t;
    freeflow += e.length_m / (e.speed_kmh / 3.6);
    const to = graph.nodes[e.to];
    pts.push([to.lat, to.lon]);
    if (cur && cur.road === e.name) {
      cur.distance_m += e.length_m;
      cur.duration_s += t;
      cur.edges.push(ei);
      continue;
    }
    const from = graph.nodes[e.from];
    const brg = graph.edgeBearing(ei);
    let maneuver = 'depart';
    let instruction = `Head ${compass(brg)} on ${e.name}`;
    if (cur) {
      const turn = angleDiff(graph.edgeBearing(cur.edges.at(-1)), brg);
      maneuver = Math.abs(turn) < 25 ? 'continue' : Math.abs(turn) > 150 ? 'uturn' : turn > 0 ? 'right' : 'left';
      instruction = maneuver === 'continue' ? `Continue onto ${e.name}` : maneuver === 'uturn' ? `Make a U-turn onto ${e.name}` : `Turn ${maneuver} onto ${e.name}`;
    }
    cur = { maneuver, instruction, road: e.name, distance_m: e.length_m, duration_s: t, location: [from.lat, from.lon], edges: [ei] };
    steps.push(cur);
  }
  steps.push({ maneuver: 'arrive', instruction: 'You have arrived', road: null, distance_m: 0, duration_s: 0, location: pts.at(-1), edges: [] });
  const congested = edges.filter((ei) => traffic.speedFor(graph.edges[ei]) < graph.edges[ei].speed_kmh * 0.5);
  return {
    distance_m: Math.round(distance),
    duration_s: Math.round(duration),
    duration_freeflow_s: Math.round(freeflow),
    traffic_delay_s: Math.round(duration - freeflow),
    congested_segments: congested.length,
    roads: [...new Set(edges.map((ei) => graph.edges[ei].name))],
    polyline: encodePolyline(pts),
    steps: steps.map(({ edges: es, ...s }) => ({ ...s, distance_m: Math.round(s.distance_m), duration_s: Math.round(s.duration_s), edge_count: es.length })),
    edge_ids: edges.map((ei) => graph.edges[ei].edge_id),
  };
}

async function computeRoute(from, to, { mode = 'fastest', algorithm = 'astar', useTraffic = true } = {}) {
  const a = graph.nearestNode(from.lat, from.lon);
  const b = graph.nearestNode(to.lat, to.lon);
  if (!a || !b) throw Object.assign(new Error('point is outside the map'), { status: 400 });
  const key = `route:${a.node_id}:${b.node_id}:${mode}:${algorithm}:${useTraffic ? traffic.version : 'ff'}`;
  const cached = await redis.get(key);
  if (cached) return { ...JSON.parse(cached), cache: 'hit' };
  const t0 = process.hrtime.bigint();
  const r = a.index === b.index ? { edges: [], explored: 1 } : graph.route(a.index, b.index, {
    mode, algorithm, speedKmh: useTraffic ? (ei) => traffic.speedFor(graph.edges[ei]) : undefined,
  });
  if (!r) throw Object.assign(new Error('no route'), { status: 404 });
  const compute_ms = Number(process.hrtime.bigint() - t0) / 1e6;
  const body = {
    mode, algorithm, traffic: useTraffic, traffic_version: traffic.version,
    snapped: { from: { node_id: a.node_id, distance_m: Math.round(a.distance) }, to: { node_id: b.node_id, distance_m: Math.round(b.distance) } },
    nodes_explored: r.explored, compute_ms: Number(compute_ms.toFixed(2)),
    ...(r.edges.length ? describe(r.edges, { useTraffic }) : { distance_m: 0, duration_s: 0, steps: [], edge_ids: [] }),
  };
  await redis.set(key, JSON.stringify(body), 'EX', config.routing.cacheTtlSeconds);
  return { ...body, cache: 'miss' };
}

const app = express();
app.get('/health', (_req, res) => res.json({ ok: true, nodes: graph.nodes.length, edges: graph.edges.length, traffic_segments: traffic.speeds.size }));

app.get('/route', async (req, res, next) => {
  try {
    res.json(await computeRoute(parsePoint(req.query.from), parsePoint(req.query.to), {
      mode: req.query.mode === 'shortest' ? 'shortest' : 'fastest',
      algorithm: req.query.algorithm === 'dijkstra' ? 'dijkstra' : 'astar',
      useTraffic: req.query.traffic !== 'false',
    }));
  } catch (err) { next(err); }
});

app.get('/traffic/segments', (req, res) => {
  const road = String(req.query.road ?? '');
  const segs = graph.edges.filter((e) => e.name === road).map((e) => {
    const live = traffic.speeds.get(e.edge_id);
    const ratio = live === undefined ? null : live / e.speed_kmh;
    return {
      edge_id: e.edge_id, from_node: e.from_node, to_node: e.to_node, limit_kmh: e.speed_kmh,
      live_kmh: live ?? null, congestion: ratio === null ? 'no data' : ratio < 0.4 ? 'heavy' : ratio < 0.7 ? 'moderate' : 'free',
    };
  });
  res.json({ road, segments: segs, observed: segs.filter((s) => s.live_kmh !== null).length });
});

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (!err.status) console.error('[routing]', err);
  res.status(err.status ?? 500).json({ error: err.status ? err.message : 'internal error' });
});

// ------------------------------------------------------------------ real-time navigation

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/navigate' });

wss.on('connection', (ws) => {
  let nav = null; // {route, edges, cum, total, idx, offCount, dest, mode, lastCheck}
  const send = (m) => ws.readyState === ws.OPEN && ws.send(JSON.stringify(m));

  async function start(from, dest, mode, reason) {
    const r = await computeRoute(from, dest, { mode });
    const edges = r.edge_ids.map((id) => graph.edgeById.get(id));
    const cum = [];
    let acc = 0;
    for (const ei of edges) { cum.push(acc); acc += graph.edges[ei].length_m; }
    const stepStarts = [];
    let n = 0;
    for (const st of r.steps) { stepStarts.push(n); n += st.edge_count; } // first edge index of each step
    nav = { route: r, edges, cum, total: acc, idx: 0, offCount: 0, dest, mode, lastCheck: Date.now(), stepStarts };
    send({ type: reason ? 'rerouted' : 'route', reason, route: r });
  }

  function remainingTime(i, t) {
    let s = 0;
    for (let k = i; k < nav.edges.length; k++) {
      const e = graph.edges[nav.edges[k]];
      const sec = e.length_m / (traffic.speedFor(e) / 3.6);
      s += k === i ? sec * (1 - t) : sec;
    }
    return s;
  }

  async function onLocation(lat, lon) {
    if (!nav) return send({ type: 'error', error: 'send {type:"start"} first' });
    const arrive = () => {
      send({ type: 'arrived' });
      nav = null;
    };
    if (haversine(lat, lon, nav.dest.lat, nav.dest.lon) < 30) return arrive();
    // Where on the route are we? Search a window ahead of the last position (no jumping back).
    let best = { d: Infinity, i: nav.idx, t: 0 };
    for (let k = Math.max(0, nav.idx - 1); k < Math.min(nav.edges.length, nav.idx + 30); k++) {
      const e = graph.edges[nav.edges[k]]; const a = graph.nodes[e.from]; const b = graph.nodes[e.to];
      const p = pointToSegment(lat, lon, a.lat, a.lon, b.lat, b.lon);
      if (p.distance < best.d) best = { d: p.distance, i: k, t: p.t };
    }
    if (best.d > config.routing.offRouteMeters) {
      nav.offCount++;
      if (nav.offCount >= 2) return start({ lat, lon }, nav.dest, nav.mode, `off route by ${Math.round(best.d)} m`); // 2 fixes: ignore one noisy fix
      return send({ type: 'progress', off_route_m: Math.round(best.d), warning: 'possibly off route' });
    }
    nav.offCount = 0;
    nav.idx = best.i;
    const remaining = nav.total - (nav.cum[best.i] + best.t * graph.edges[nav.edges[best.i]].length_m);
    const eta = remainingTime(best.i, best.t);
    // Arrival is decided AFTER updating progress (the end of the route is the snapped destination).
    if (remaining < 25) return arrive();

    // Traffic changed? Periodically look for a clearly faster route from here.
    if (Date.now() - nav.lastCheck > config.routing.trafficRecheckMs) {
      nav.lastCheck = Date.now();
      const alt = await computeRoute({ lat, lon }, nav.dest, { mode: nav.mode });
      if (alt.duration_s < eta * 0.85 && eta - alt.duration_s > 60) {
        return start({ lat, lon }, nav.dest, nav.mode, `traffic: new route saves ${Math.round(eta - alt.duration_s)} s`);
      }
    }
    const nextStep = nav.route.steps.find((_, si) => nav.stepStarts[si] > best.i); // next maneuver ahead of us
    return send({ type: 'progress', remaining_m: Math.round(remaining), eta_s: Math.round(eta), on_road: graph.edges[nav.edges[best.i]].name, next: nextStep?.instruction ?? 'Arrive' });
  }

  let chain = Promise.resolve();
  ws.on('message', (raw) => {
    chain = chain.then(async () => {
      const m = JSON.parse(raw);
      if (m.type === 'start') return start(m.from, m.to, m.mode ?? 'fastest');
      if (m.type === 'location') return onLocation(m.lat, m.lon);
      return send({ type: 'error', error: 'unknown message' });
    }).catch((err) => send({ type: 'error', error: err.message }));
  });
});

server.listen(config.port, () => console.log(`[routing] :${config.port} graph ${graph.nodes.length} nodes / ${graph.edges.length} segments`));
