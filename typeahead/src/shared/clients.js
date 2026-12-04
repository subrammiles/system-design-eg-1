import pg from 'pg';
import Redis from 'ioredis';

export const config = {
  port: Number(process.env.PORT ?? 3000),
  instance: process.env.INSTANCE ?? 'local',
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://typeahead:typeahead@localhost:5460/typeahead',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6411',
  buildIntervalMs: Number(process.env.BUILD_INTERVAL_MS ?? 8000),
  topK: 10,           // suggestions stored per trie node
  maxPrefixLen: 30,   // nobody types 30 characters and still wants suggestions
  halfLifeDays: 7,    // a search from 7 days ago counts half as much as one from today
  windowDays: 30,     // older counts are ignored
};

export function createPg() {
  return new pg.Pool({ connectionString: config.databaseUrl, max: 5 });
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
