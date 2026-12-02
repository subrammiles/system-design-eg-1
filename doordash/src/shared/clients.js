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

export function createPg(max = 20) {
  const pool = new pg.Pool({ connectionString: config.databaseUrl, max });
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

/** Transactional outbox: the event commits (or not) together with the state change. */
export function outbox(c, topic, key, payload, traceId) {
  return c.query('INSERT INTO outbox (topic, key, payload, trace_id) VALUES ($1, $2, $3, $4)',
    [topic, String(key), { ...payload, at: Date.now() }, traceId ?? null]);
}

export const kafka = new Kafka({ clientId: `doordash-${config.city}`, brokers: config.kafkaBrokers, logLevel: logLevel.ERROR });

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

/** Run a Kafka consumer; handler(event, {topic, traceId, partition}). Errors are retried a few times then logged. */
export async function consume(groupId, topics, handler, opts = {}) {
  const consumer = kafka.consumer({ groupId, sessionTimeout: 15_000, heartbeatInterval: 3000, ...opts });
  await retry('kafka', () => consumer.connect());
  await consumer.subscribe({ topics });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const e = JSON.parse(message.value.toString());
      const traceId = message.headers?.trace_id?.toString();
      for (let attempt = 1; ; attempt++) {
        try {
          return await handler(e, { topic, partition, traceId });
        } catch (err) {
          console.error(`[${groupId}] ${e.type ?? topic} attempt ${attempt}:`, err.message);
          if (attempt >= 5) return undefined; // poison message: logged, skipped (a DLQ in production)
          await sleep(300 * attempt);
        }
      }
    },
  });
  return consumer;
}

/** Elasticsearch over plain HTTP. */
export async function es(method, path, body, { ndjson = false, ok404 = false } = {}) {
  const res = await fetch(`${config.esUrl}${path}`, {
    method,
    headers: { 'content-type': ndjson ? 'application/x-ndjson' : 'application/json' },
    body: body === undefined ? undefined : ndjson ? body : JSON.stringify(body),
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok && !(ok404 && res.status === 404)) {
    const err = new Error(`ES ${method} ${path} -> ${res.status} ${JSON.stringify(json.error ?? json).slice(0, 300)}`);
    err.status = res.status;
    throw err;
  }
  return json;
}

/** ClickHouse over its HTTP interface. */
export async function clickhouse(query, rows) {
  const u = new URL(config.clickhouseUrl);
  const auth = Buffer.from(`${decodeURIComponent(u.username)}:${decodeURIComponent(u.password)}`).toString('base64');
  u.username = '';
  u.password = '';
  u.searchParams.set('query', query);
  const res = await fetch(u, {
    method: 'POST', headers: { authorization: `Basic ${auth}` },
    body: rows ? rows.map((r) => JSON.stringify(r)).join('\n') : undefined,
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`ClickHouse ${res.status}: ${text.slice(0, 300)}`);
  return text;
}

export async function loadGraph(pool) {
  const nodes = (await pool.query('SELECT node_id, lat, lon FROM road_nodes')).rows;
  const edges = (await pool.query('SELECT edge_id, from_node, to_node, length_m, speed_kmh, road_class, name FROM road_edges ORDER BY edge_id')).rows;
  return new RoadGraph(nodes, edges);
}

/** Minimal tracing: spans appended to trace:{id}; the id travels in HTTP, Kafka headers and socket messages. */
export function tracer(redis, service) {
  return (traceId, op, detail = {}) => {
    if (!traceId) return Promise.resolve();
    return redis.multi()
      .rpush(`trace:${traceId}`, JSON.stringify({ at: Date.now(), service, op, ...detail }))
      .expire(`trace:${traceId}`, 3600).exec().catch(() => {});
  };
}
