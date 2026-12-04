import pg from 'pg';
import Redis from 'ioredis';

const num = (name, def) => Number(process.env[name] ?? def);

export const config = {
  port: num('PORT', 3000),
  instance: process.env.INSTANCE ?? 'local',
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://notify:notify@localhost:5461/notify',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6412',
  providersUrl: process.env.PROVIDERS_URL ?? 'http://localhost:3502',
  retryBaseMs: num('RETRY_BASE_MS', 200),
  maxAttempts: num('MAX_ATTEMPTS', 4),
  providerTimeoutMs: num('PROVIDER_TIMEOUT_MS', 800),
  circuitThreshold: num('CIRCUIT_THRESHOLD', 3),
  circuitOpenMs: num('CIRCUIT_OPEN_MS', 3000),
  marketingDailyCap: num('MARKETING_DAILY_CAP', 2),
};

export function createPg() {
  return new pg.Pool({ connectionString: config.databaseUrl, max: 10 });
}

export function createRedis() {
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: 3 });
  r.on('error', (err) => console.error('[redis]', err.message));
  return r;
}

export async function retry(what, fn, attempts = 60) {
  for (let i = 1; ; i++) {
    try { return await fn(); } catch (err) {
      if (i >= attempts) throw err;
      console.log(`waiting for ${what} (${err.message})...`);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}
