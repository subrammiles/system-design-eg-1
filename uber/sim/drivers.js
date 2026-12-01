// Driver fleet simulator (the "Driver 1..n" boxes): background supply for the demo.
//
// Each simulated driver: registers, goes online, connects a WebSocket, pings GPS every 2 s while
// cruising the road graph; on an offer accepts (85%, picky drivers 40%) after 0.5-1.5 s; once
// confirmed drives the real route to the pickup, arrives, starts, drives to the drop, completes.
// Time runs SIM_SPEEDUP times faster than real so trips finish in seconds.
// Fleet vehicles are MINI/SEDAN only; the demo script drives its own XL cars deterministically.
import WebSocket from 'ws';
import { config } from '../src/shared/config.js';
import { createPg, loadGraph, retry, sleep } from '../src/shared/clients.js';
import { haversine } from '../src/shared/geo.js';
import { CENTER } from '../src/shared/cityGen.js';

const N = Number(process.env.SIM_DRIVERS ?? 40);
const SPEEDUP = Number(process.env.SIM_SPEEDUP ?? 6);
const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const graph = await loadGraph(pool);
let seed = 11;
const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
const api = async (method, path, token, body) => {
  const r = await fetch(`${config.apiUrl}${path}`, { method, headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) }, body: body && JSON.stringify(body) });
  return r.json();
};

function pathBetween(fromIdx, toIdx) {
  const r = fromIdx === toIdx ? null : graph.route(fromIdx, toIdx, { mode: 'fastest' });
  return r ? r.edges : [];
}
function randomNodeNearCentre(km) {
  for (;;) {
    const i = Math.floor(rand() * graph.nodes.length);
    if (haversine(graph.nodes[i].lat, graph.nodes[i].lon, CENTER.lat, CENTER.lon) < km * 1000) return i;
  }
}

class Driver {
  constructor(i) {
    this.i = i;
    this.vehicle = rand() < 0.75 ? 'MINI' : 'SEDAN';
    this.picky = i % 7 === 0;
    this.state = 'IDLE';
    this.node = randomNodeNearCentre(4);
    this.path = [];
    this.k = 0;
    this.pos = 0;
    this.ride = null;
  }

  get position() {
    if (!this.path.length) return { lat: graph.nodes[this.node].lat, lon: graph.nodes[this.node].lon };
    const e = graph.edges[this.path[this.k]];
    const a = graph.nodes[e.from]; const b = graph.nodes[e.to];
    const t = this.pos / e.length_m;
    return { lat: a.lat + (b.lat - a.lat) * t, lon: a.lon + (b.lon - a.lon) * t };
  }

  async start() {
    const u = await api('POST', '/users', null, { name: `Driver ${this.i}`, role: 'DRIVER', vehicle_type: this.vehicle });
    this.id = u.user_id;
    this.token = u.token;
    await api('POST', '/drivers/me/online', this.token, this.position);
    this.connect();
    this.cruise();
    setInterval(() => this.tick(2).catch((e) => console.error(`[sim ${this.i}]`, e.message)), 2000);
  }

  connect() {
    this.ws = new WebSocket(`${config.wsUrl}?token=${encodeURIComponent(this.token)}`);
    this.ws.on('message', (raw) => this.onMessage(JSON.parse(raw)).catch(() => {}));
    this.ws.on('close', () => setTimeout(() => this.connect(), 1000 + rand() * 2000));
    this.ws.on('error', () => {});
  }

  send(m) {
    if (this.ws?.readyState === WebSocket.OPEN) this.ws.send(JSON.stringify(m));
  }

  cruise() {
    this.path = pathBetween(this.currentNode(), randomNodeNearCentre(4.5));
    this.k = 0;
    this.pos = 0;
  }

  currentNode() {
    return this.path.length ? graph.edges[this.path[this.k]].from : this.node;
  }

  driveTo(p) {
    const target = graph.nearestNode(p.lat, p.lon).index;
    this.path = pathBetween(this.currentNode(), target);
    this.k = 0;
    this.pos = 0;
    if (!this.path.length) this.node = target;
  }

  async onMessage(m) {
    if (m.type === 'ride_offer' && this.state === 'IDLE') {
      await sleep(500 + rand() * 1000);
      this.send({ type: 'offer_response', ride_id: m.ride_id, accept: rand() < (this.picky ? 0.4 : 0.85), trace_id: m.trace_id });
    } else if (m.type === 'offer_confirmed') {
      this.state = 'TO_PICKUP';
      this.ride = m;
      this.driveTo(m.pickup);
    } else if (m.type === 'ride_cancelled') {
      this.state = 'IDLE';
      this.ride = null;
      this.cruise();
    }
  }

  /** Advance dt seconds (x SPEEDUP), ping, and handle arrivals. */
  async tick(dt) {
    let remaining = dt * SPEEDUP;
    while (remaining > 0 && this.path.length) {
      const e = graph.edges[this.path[this.k]];
      const v = (e.speed_kmh / 3.6) * 0.85;
      const need = (e.length_m - this.pos) / v;
      if (need > remaining) { this.pos += v * remaining; remaining = 0; break; }
      remaining -= need;
      this.k++;
      this.pos = 0;
      if (this.k >= this.path.length) { this.node = e.to; this.path = []; }
    }
    this.send({ type: 'ping', ...this.position });
    if (this.path.length) return;
    if (this.state === 'IDLE') return this.cruise();
    if (this.state === 'TO_PICKUP') {
      this.state = 'WAITING';
      await api('POST', `/rides/${this.ride.ride_id}/arrived`, this.token);
      await sleep(1500);
      await api('POST', `/rides/${this.ride.ride_id}/start`, this.token);
      this.state = 'TO_DROP';
      this.driveTo(this.ride.drop);
    } else if (this.state === 'TO_DROP') {
      this.state = 'IDLE';
      await api('POST', `/rides/${this.ride.ride_id}/complete`, this.token);
      this.ride = null;
      this.cruise();
    }
    return undefined;
  }
}

await retry('api', () => fetch(`${config.apiUrl}/health`).then((r) => { if (!r.ok) throw new Error('api not ready'); }));
for (let i = 1; i <= N; i++) {
  await new Driver(i).start();
  await sleep(50);
}
console.log(`[sim] ${N} drivers online (speed-up x${SPEEDUP})`);
