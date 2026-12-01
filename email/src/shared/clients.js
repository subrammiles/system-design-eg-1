import { promises as dnsPromises } from 'node:dns';
import Redis from 'ioredis';
import pg from 'pg';
import { S3Client } from '@aws-sdk/client-s3';
import { config } from './config.js';

pg.types.setTypeParser(20, (v) => Number(v)); // BIGINT ids / sizes are < 2^53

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

export function createS3() {
  return new S3Client({
    region: 'us-east-1',
    endpoint: config.s3.endpoint,
    forcePathStyle: true,
    credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
  });
}

/** DNS resolver pointed at the mail DNS (MX/TXT/A for the .test domains). */
export function createResolver(server = config.dnsServer) {
  const r = new dnsPromises.Resolver({ timeout: 2000, tries: 2 });
  r.setServers([server]);
  return r;
}

/** mailauth-compatible resolver: (name, rrtype) -> records */
export const mailauthResolver = (resolver) => (name, rr) => resolver.resolve(name, rr);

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
