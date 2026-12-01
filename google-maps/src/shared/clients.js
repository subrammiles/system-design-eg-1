import Redis from 'ioredis';
import pg from 'pg';
import { config } from './config.js';
import { RoadGraph } from './graph.js';

pg.types.setTypeParser(20, (v) => Number(v));
pg.types.setTypeParser(1700, (v) => Number(v)); // NUMERIC (ratings)

export function createPg() {
  const pool = new pg.Pool({ connectionString: config.databaseUrl, max: 20 });
  pool.on('error', (err) => console.error('[pg]', err.message));
  return pool;
}

export function createRedis(name = 'redis') {
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: 3 });
  r.on('error', (err) => console.error(`[${name}]`, err.message));
  return r;
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function retry(name, fn, attempts = 60) {
  for (let i = 1; ; i++) {
    try {
      return await fn();
    } catch (err) {
      if (i >= attempts) throw err;
      console.log(`[${name}] not ready (${err.message.slice(0, 80)}), retrying...`);
      await sleep(1000);
    }
  }
}

/** Load the road graph from the database into memory (each routing/tile/traffic instance holds a copy). */
export async function loadGraph(pool) {
  const nodes = (await pool.query('SELECT node_id, lat, lon FROM road_nodes')).rows;
  const edges = (await pool.query('SELECT edge_id, from_node, to_node, length_m, speed_kmh, road_class, name FROM road_edges ORDER BY edge_id')).rows;
  return new RoadGraph(nodes, edges);
}

/** Live traffic: per-edge speeds written by the traffic stream processor. */
export class TrafficSnapshot {
  constructor(redis, maxAgeMs) {
    this.redis = redis;
    this.maxAgeMs = maxAgeMs;
    this.speeds = new Map(); // edge_id -> kmh (fresh observations only)
    this.version = 0;
  }

  async refresh() {
    const [speeds, ts] = await Promise.all([this.redis.hgetall('traffic:speed'), this.redis.hgetall('traffic:ts')]);
    const now = Date.now();
    const next = new Map();
    for (const [edgeId, kmh] of Object.entries(speeds)) {
      if (now - Number(ts[edgeId] ?? 0) <= this.maxAgeMs) next.set(Number(edgeId), Number(kmh));
    }
    this.speeds = next;
    this.version = Number((await this.redis.get('traffic:version')) ?? 0);
    return this;
  }

  /** Live speed for an edge, never above the limit (keeps the A* heuristic admissible). */
  speedFor(edge) {
    const live = this.speeds.get(edge.edge_id);
    return live === undefined ? edge.speed_kmh : Math.min(edge.speed_kmh, Math.max(1, live));
  }
}
