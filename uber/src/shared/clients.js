import cassandra from 'cassandra-driver';
import Redis from 'ioredis';
import { Kafka, logLevel } from 'kafkajs';
import pg from 'pg';
import { config } from './config.js';
import { RoadGraph } from './graph.js';

pg.types.setTypeParser(20, (v) => Number(v));
pg.types.setTypeParser(1700, (v) => Number(v));

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function retry(name, fn, attempts = 90) {
  for (let i = 1; ; i++) {
    try {
      return await fn();
    } catch (err) {
      if (i >= attempts) throw err;
      console.log(`[${name}] not ready (${String(err.message).slice(0, 80)}), retrying...`);
      await sleep(2000);
    }
  }
}

export function createPg() {
  const pool = new pg.Pool({ connectionString: config.databaseUrl, max: 20 });
  pool.on('error', (err) => console.error('[pg]', err.message));
  return pool;
}

export function createRedis(name = 'redis') {
  // A subscriber connection skips the INFO ready-check (not allowed once in subscriber mode).
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: 3, enableReadyCheck: !name.endsWith('-sub') });
  r.on('error', (err) => console.error(`[${name}]`, err.message));
  return r;
}

export async function withTx(pool, fn) {
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    const out = await fn(c);
    await c.query('COMMIT');
    return out;
  } catch (err) {
    await c.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    c.release();
  }
}

export const kafka = new Kafka({ clientId: `uber-${config.region}`, brokers: config.kafkaBrokers, logLevel: logLevel.WARN });

export async function createProducer() {
  const p = kafka.producer({ allowAutoTopicCreation: false });
  await retry('kafka', () => p.connect());
  return {
    raw: p,
    send: (topic, key, value, traceId) => p.send({
      topic, messages: [{ key: String(key), value: JSON.stringify(value), headers: traceId ? { trace_id: traceId } : {} }],
    }),
  };
}

export function createCassandra() {
  return new cassandra.Client({
    contactPoints: config.cassandra.contactPoints, localDataCenter: 'datacenter1', keyspace: config.cassandra.keyspace,
    queryOptions: { prepare: true, consistency: cassandra.types.consistencies.localQuorum },
  });
}

export async function loadGraph(pool) {
  const nodes = (await pool.query('SELECT node_id, lat, lon FROM road_nodes')).rows;
  const edges = (await pool.query('SELECT edge_id, from_node, to_node, length_m, speed_kmh, road_class, name FROM road_edges ORDER BY edge_id')).rows;
  return new RoadGraph(nodes, edges);
}

/**
 * Minimal distributed tracing: every hop appends a span to trace:{id} (Redis list, 1 h TTL).
 * The trace id is born at the gateway (X-Request-Id) and travels in HTTP headers, Kafka
 * headers and WebSocket messages, so GET /traces/:id shows the ride's path across services.
 */
export function tracer(redis, service) {
  return (traceId, op, detail = {}) => {
    if (!traceId) return Promise.resolve();
    return redis.multi()
      .rpush(`trace:${traceId}`, JSON.stringify({ at: Date.now(), service, op, ...detail }))
      .expire(`trace:${traceId}`, 3600).exec().catch(() => {});
  };
}
