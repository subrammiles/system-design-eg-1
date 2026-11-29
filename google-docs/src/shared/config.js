const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  serverId: env('SERVER_ID', `collab-${process.pid}`),
  port: num('PORT', 8090),
  // URLs clients use to reach THIS server (returned when it owns a document).
  publicHttpUrl: env('PUBLIC_HTTP_URL', `http://localhost:${env('PORT', 8090)}`),
  publicWsUrl: env('PUBLIC_WS_URL', `ws://localhost:${env('PORT', 8090)}`),

  authSecret: env('AUTH_SECRET', 'dev-only-secret-change-me'),
  databaseUrl: env('DATABASE_URL', 'postgres://docs:docs@localhost:5432/docs'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),

  ownership: {
    leaseMs: num('OWNER_LEASE_MS', 10_000),   // owner must renew within this window
    renewMs: num('OWNER_RENEW_MS', 3_000),
  },
  session: {
    idleMs: num('SESSION_IDLE_MS', 60_000),         // hot -> cold: unload docs nobody has open
    snapshotEvery: num('SNAPSHOT_EVERY', 100),      // snapshot every N accepted ops
    historyInMemory: num('HISTORY_IN_MEMORY', 2000),
    opsPerSecond: num('OPS_PER_SECOND', 50),        // per connection rate limit
    maxDocChars: num('MAX_DOC_CHARS', 1_000_000),
  },
};
