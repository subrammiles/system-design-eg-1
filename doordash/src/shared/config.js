const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  city: env('CITY', 'blr'),                 // every key/topic/index is per city (= shard)
  port: num('PORT', 3000),
  instanceId: env('INSTANCE_ID', `${process.env.HOSTNAME ?? 'local'}-${process.pid}`),
  gatewayId: env('GATEWAY_ID', `ws-${process.pid}`),
  authSecret: env('AUTH_SECRET', 'dev-only-secret-change-me'),
  adminKey: env('ADMIN_KEY', 'dev-admin-key'),
  databaseUrl: env('DATABASE_URL', 'postgres://dd:dd@localhost:5432/doordash'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  esUrl: env('ES_URL', 'http://localhost:9200'),
  clickhouseUrl: env('CLICKHOUSE_URL', 'http://dd:dd@localhost:8123'),
  paymentGatewayUrl: env('PAYMENT_GATEWAY_URL', 'http://localhost:4001'),
  apiUrl: env('API_URL', 'http://localhost:3000'),
  wsUrl: env('WS_URL', 'ws://localhost:8080/ws'),

  topics: {
    orders: 'order-events',             // key order_id      saga steps, notifications, analytics
    dispatch: 'dispatch-events',        // key H3 zone (res 6) of the restaurant: one dispatcher owns a zone
    locations: 'courier-locations',     // key courier_id    -> Redis (real-time) + ClickHouse (analytics)
    catalog: 'catalog-changes',         // key restaurant_id CDC of the write side -> Elasticsearch + Redis read side
  },
  partitions: num('KAFKA_PARTITIONS', 6),

  h3: {
    zoneRes: 6,      // ~3.7 km edge: dispatch shard (Kafka partition key)
    cellRes: 8,      // ~0.5 km edge: courier supply index, rings for candidate search
    marketRes: 7,    // ~1.4 km edge: surge + scarcity
  },

  discovery: {
    radiusM: num('DISCOVERY_RADIUS_M', 5000),
    contractedRadiusM: num('CONTRACTED_RADIUS_M', 3000), // few couriers -> hide far restaurants
    cacheTtlS: num('DISCOVERY_CACHE_TTL_S', 30),
    menuCdnTtlS: num('MENU_CDN_TTL_S', 60),
  },
  location: {
    staleSeconds: num('COURIER_STALE_SECONDS', 30),
    maxJumpKmh: num('MAX_JUMP_KMH', 150),
    snapMaxM: num('SNAP_MAX_M', 40),     // farther than this from any road -> keep the raw point
    geofenceM: num('GEOFENCE_M', 120),   // must be this close to the restaurant / drop to pick up / deliver
  },
  dispatch: {
    rings: env('DISPATCH_RINGS', '1,2,4').split(',').map(Number), // H3 res-8 rings around the restaurant
    batchSize: num('DISPATCH_BATCH', 3),
    offerTimeoutMs: num('OFFER_TIMEOUT_MS', 15_000),
    maxRounds: num('DISPATCH_MAX_ROUNDS', 4),
    etaCandidates: num('ETA_CANDIDATES', 10),
    maxPickupM: num('MAX_PICKUP_M', 3000),            // never send a courier more than 3 km (straight line) to a restaurant
    pickupLeadS: num('PICKUP_LEAD_S', 300),           // JIT: start matching ready_at - lead
    batchReadyWindowS: num('BATCH_READY_WINDOW_S', 300), // orders ready within 5 min of each other ...
    batchDropRadiusM: num('BATCH_DROP_RADIUS_M', 2000),  // ... going to drops this close -> one courier
    courierCapacity: num('COURIER_CAPACITY', 2),
  },
  orders: {
    acceptTimeoutS: num('ACCEPT_TIMEOUT_S', 120),     // restaurant must accept within this, else auto-reject
    cancelGraceS: num('CANCEL_GRACE_S', 60),          // full refund within the grace period
  },
  pricing: { // paise
    deliveryBase: num('DELIVERY_BASE', 2000), deliveryPerKm: num('DELIVERY_PER_KM', 800), freeKm: 2,
    taxRate: 0.05, surgeCap: 2.0, premiumFreeDeliveryAbove: 19900, smallOrderFee: 1500, smallOrderBelow: 14900,
  },
};
