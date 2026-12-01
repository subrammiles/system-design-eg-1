// In-memory road graph + routing. Real routing engines keep the graph in RAM (the "graph DB"
// is the source the services load from); a city of this size is a few hundred KB.
//
//   adjacency    CSR arrays (offsets into a flat edge list): cache-friendly, no per-node objects
//   routing      Dijkstra or A* over travel TIME (fastest, traffic-aware) or DISTANCE (shortest)
//                A*: f(n) = g(n) + h(n), h = straight-line distance (/ max speed for time) - admissible,
//                so A* returns the same optimum as Dijkstra while exploring far fewer nodes
//   spatial idx  uniform grid over nodes and edges: snap a GPS point to the nearest road
import { angleDiff, bearing, haversine, pointToSegment } from './geo.js';

class MinHeap {
  constructor() { this.k = []; this.v = []; }
  get size() { return this.k.length; }
  push(key, val) {
    const k = this.k; const v = this.v; let i = k.length;
    k.push(key); v.push(val);
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (k[p] <= key) break;
      k[i] = k[p]; v[i] = v[p]; i = p;
    }
    k[i] = key; v[i] = val;
  }
  pop() {
    const k = this.k; const v = this.v;
    const topV = v[0]; const topK = k[0];
    const lk = k.pop(); const lv = v.pop();
    if (k.length) {
      let i = 0;
      for (;;) {
        const l = 2 * i + 1; const r = l + 1; let m = i; let mk = lk;
        if (l < k.length && k[l] < mk) { m = l; mk = k[l]; }
        if (r < k.length && k[r] < mk) { m = r; mk = k[r]; }
        if (m === i) break;
        k[i] = k[m]; v[i] = v[m]; i = m;
      }
      k[i] = lk; v[i] = lv;
    }
    return [topK, topV];
  }
}

export class RoadGraph {
  /**
   * @param {Array<{node_id, lat, lon}>} nodes
   * @param {Array<{edge_id, from_node, to_node, length_m, speed_kmh, road_class, name}>} edges  (directed)
   */
  constructor(nodes, edges, { cellDeg = 0.003 } = {}) {
    this.nodes = nodes;
    this.idx = new Map(nodes.map((n, i) => [n.node_id, i]));
    this.edges = edges.map((e) => ({ ...e, from: this.idx.get(e.from_node), to: this.idx.get(e.to_node) }));
    this.edgeById = new Map(this.edges.map((e, i) => [e.edge_id, i]));
    this.maxSpeedMps = Math.max(...edges.map((e) => e.speed_kmh)) / 3.6;

    // CSR adjacency
    const n = nodes.length;
    this.off = new Int32Array(n + 1);
    for (const e of this.edges) this.off[e.from + 1]++;
    for (let i = 0; i < n; i++) this.off[i + 1] += this.off[i];
    this.adj = new Int32Array(this.edges.length);
    const fill = this.off.slice(0, n);
    this.edges.forEach((e, i) => { this.adj[fill[e.from]++] = i; });

    // Spatial grid (nodes and edge midpoints)
    this.cellDeg = cellDeg;
    this.nodeGrid = new Map();
    this.edgeGrid = new Map();
    nodes.forEach((nd, i) => this.addToGrid(this.nodeGrid, nd.lat, nd.lon, i));
    this.edges.forEach((e, i) => {
      const a = nodes[e.from]; const b = nodes[e.to];
      // index the edge in every cell it touches (sampled along its length)
      const steps = Math.max(1, Math.ceil(e.length_m / 100));
      const seen = new Set();
      for (let s = 0; s <= steps; s++) {
        const lat = a.lat + ((b.lat - a.lat) * s) / steps;
        const lon = a.lon + ((b.lon - a.lon) * s) / steps;
        const key = this.cellKey(lat, lon);
        if (!seen.has(key)) { seen.add(key); this.addToGrid(this.edgeGrid, lat, lon, i); }
      }
    });
  }

  cellKey(lat, lon) {
    return `${Math.floor(lat / this.cellDeg)}:${Math.floor(lon / this.cellDeg)}`;
  }

  addToGrid(grid, lat, lon, item) {
    const k = this.cellKey(lat, lon);
    if (!grid.has(k)) grid.set(k, []);
    grid.get(k).push(item);
  }

  *nearbyCells(grid, lat, lon, ring) {
    const r = Math.floor(lat / this.cellDeg); const c = Math.floor(lon / this.cellDeg);
    for (let dr = -ring; dr <= ring; dr++) for (let dc = -ring; dc <= ring; dc++) yield* grid.get(`${r + dr}:${c + dc}`) ?? [];
  }

  nearestNode(lat, lon) {
    for (let ring = 1; ring <= 6; ring++) {
      let best = -1; let bestD = Infinity;
      for (const i of this.nearbyCells(this.nodeGrid, lat, lon, ring)) {
        const d = haversine(lat, lon, this.nodes[i].lat, this.nodes[i].lon);
        if (d < bestD) { bestD = d; best = i; }
      }
      if (best >= 0) return { index: best, node_id: this.nodes[best].node_id, distance: bestD };
    }
    return null;
  }

  /** Candidate road segments near a GPS point (for map matching), closest first. */
  nearestEdges(lat, lon, maxDist = 40) {
    const out = new Map();
    for (const i of this.nearbyCells(this.edgeGrid, lat, lon, 1)) {
      if (out.has(i)) continue;
      const e = this.edges[i]; const a = this.nodes[e.from]; const b = this.nodes[e.to];
      const p = pointToSegment(lat, lon, a.lat, a.lon, b.lat, b.lon);
      if (p.distance <= maxDist) out.set(i, { edge: i, edge_id: e.edge_id, distance: p.distance, t: p.t, bearing: bearing(a.lat, a.lon, b.lat, b.lon) });
    }
    return [...out.values()].sort((x, y) => x.distance - y.distance);
  }

  /** Map-match one GPS point: nearest edge whose direction agrees with the travel heading. */
  matchEdge(lat, lon, heading, maxDist = 35) {
    const cands = this.nearestEdges(lat, lon, maxDist);
    if (heading == null) return cands[0] ?? null;
    return cands.find((c) => Math.abs(angleDiff(c.bearing, heading)) <= 45) ?? null;
  }

  edgeBearing(i) {
    const e = this.edges[i]; const a = this.nodes[e.from]; const b = this.nodes[e.to];
    return bearing(a.lat, a.lon, b.lat, b.lon);
  }

  /**
   * @param {number} src  node index
   * @param {number} dst  node index
   * @param {object} o
   * @param {'fastest'|'shortest'} o.mode
   * @param {'astar'|'dijkstra'} o.algorithm
   * @param {(edgeIndex: number) => number} [o.speedKmh]  live speed per edge (traffic); default: speed limit
   */
  route(src, dst, { mode = 'fastest', algorithm = 'astar', speedKmh } = {}) {
    const n = this.nodes.length;
    const dist = new Float64Array(n).fill(Infinity);
    const prevEdge = new Int32Array(n).fill(-1);
    const done = new Uint8Array(n);
    const goal = this.nodes[dst];
    const h = (i) => {
      if (algorithm !== 'astar') return 0;
      const d = haversine(this.nodes[i].lat, this.nodes[i].lon, goal.lat, goal.lon);
      return mode === 'fastest' ? d / this.maxSpeedMps : d;
    };
    const cost = (ei) => {
      const e = this.edges[ei];
      if (mode === 'shortest') return e.length_m;
      const kmh = Math.max(1, speedKmh ? speedKmh(ei) : e.speed_kmh);
      return e.length_m / (kmh / 3.6);
    };
    const heap = new MinHeap();
    dist[src] = 0;
    heap.push(h(src), src);
    let explored = 0;
    while (heap.size) {
      const [, u] = heap.pop();
      if (done[u]) continue;
      done[u] = 1;
      explored++;
      if (u === dst) break;
      for (let k = this.off[u]; k < this.off[u + 1]; k++) {
        const ei = this.adj[k];
        const v = this.edges[ei].to;
        if (done[v]) continue;
        const nd = dist[u] + cost(ei);
        if (nd < dist[v]) {
          dist[v] = nd;
          prevEdge[v] = ei;
          heap.push(nd + h(v), v);
        }
      }
    }
    if (dist[dst] === Infinity) return null;
    const path = [];
    for (let v = dst; v !== src; v = this.edges[prevEdge[v]].from) path.push(prevEdge[v]);
    path.reverse();
    return { edges: path, cost: dist[dst], explored };
  }
}
