const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  authSecret: env('AUTH_SECRET', 'dev-only-secret-change-me'),
  searchPort: num('SEARCH_PORT', 3002),
  bookingPort: num('BOOKING_PORT', 3001),
  databaseUrl: env('DATABASE_URL', 'postgres://flights:flights@localhost:5432/flights'),
  // Search reads go to a replica in production; here a read-only role on the same server.
  searchDatabaseUrl: env('SEARCH_DATABASE_URL', env('DATABASE_URL', 'postgres://flights:flights@localhost:5432/flights')),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  paymentGatewayUrl: env('PAYMENT_GATEWAY_URL', 'http://localhost:4001'),
  gdsUrl: env('GDS_URL', 'http://localhost:4101'),

  hold: {
    ttlSeconds: num('HOLD_TTL_SECONDS', 600),         // reserve for 10 minutes while paying
    allowCustomTtl: env('ALLOW_CUSTOM_HOLD_TTL', 'false') === 'true', // demo/test hook
    paymentGraceSeconds: num('PAYMENT_GRACE_SECONDS', 120), // a hold in PAYMENT_PENDING isn't expired blindly
    maxSeatsPerBooking: num('MAX_SEATS_PER_BOOKING', 9),
  },
  search: {
    cacheTtlSeconds: num('SEARCH_CACHE_TTL', 300),      // schedules: cache 5 min
    gdsTimeoutMs: num('GDS_TIMEOUT_MS', 800),
  },
  payment: { timeoutMs: num('PAYMENT_TIMEOUT_MS', 3000) },
  quote: { ttlSeconds: num('QUOTE_TTL_SECONDS', 600) },  // a quoted price is honoured for 10 min
  admission: { ratePerSecond: num('ADMISSION_RATE', 20) }, // flash-sale waiting room drain rate
  rateLimit: { holdsPerMinute: num('HOLDS_PER_MINUTE', 30) },
  workerTickMs: num('WORKER_TICK_MS', 1000),
};
