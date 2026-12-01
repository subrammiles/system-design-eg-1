const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  region: env('REGION', 'blr'),               // "each region = mini Uber": every key/topic is regional
  port: num('PORT', 3000),
  gatewayId: env('GATEWAY_ID', `ws-${process.pid}`),
  authSecret: env('AUTH_SECRET', 'dev-only-secret-change-me'),
  digestKey: env('STATE_DIGEST_KEY', 'dev-only-digest-key-change-me-32b'), // encrypts driver-held trip state
  databaseUrl: env('DATABASE_URL', 'postgres://uber:uber@localhost:5432/uber'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  cassandra: { contactPoints: env('CASSANDRA_CONTACT_POINTS', 'localhost').split(','), keyspace: 'uber' },
  paymentGatewayUrl: env('PAYMENT_GATEWAY_URL', 'http://localhost:4001'),
  apiUrl: env('API_URL', 'http://localhost:3000'),
  wsUrl: env('WS_URL', 'ws://localhost:8080/ws'),

  topics: {
    driverLocations: 'driver-locations', // key driver_id   (warm path -> Cassandra, analytics)
    dispatch: 'dispatch-events',         // key pickup cell  (ride requests + driver responses: one owner per cell)
    trips: 'trip-events',                // key ride_id      (payments, archiver, analytics, notifications)
  },
  partitions: num('KAFKA_PARTITIONS', 6),

  location: {
    staleSeconds: num('DRIVER_STALE_SECONDS', 30),      // no ping for 30 s -> not dispatchable
    fanoutThrottleMs: num('FANOUT_THROTTLE_MS', 2000),  // "nearby cars" map updates per driver
    maxJumpKmh: num('MAX_JUMP_KMH', 200),
  },
  dispatch: {
    radiiMeters: env('DISPATCH_RADII', '1000,3000,5000').split(',').map(Number), // expanding search ring
    batchSize: num('DISPATCH_BATCH', 3),                 // offer to top-N at once, first accept wins
    offerTimeoutMs: num('OFFER_TIMEOUT_MS', 10_000),
    maxRounds: num('DISPATCH_MAX_ROUNDS', 4),
    etaCandidates: num('ETA_CANDIDATES', 10),            // road-network ETA for the 10 straight-line nearest
    minRating: num('MIN_DRIVER_RATING', 4.0),
  },
  pricing: {
    base: num('FARE_BASE', 5000), perKm: num('FARE_PER_KM', 1200), perMin: num('FARE_PER_MIN', 200), minimum: num('FARE_MIN', 8000), // paise
    vehicleMultiplier: { MINI: 1.0, SEDAN: 1.3, XL: 1.7 },
    quoteTtlSeconds: num('QUOTE_TTL_SECONDS', 120),
    surgeCap: num('SURGE_CAP', 3.0),
    surgeWindowMs: num('SURGE_WINDOW_MS', 5 * 60_000),
  },
  scheduler: { leadSeconds: num('SCHEDULE_LEAD_SECONDS', 600) }, // dispatch scheduled rides 10 min early
};
