const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  databaseUrl: env('DATABASE_URL', 'postgres://maps:maps@localhost:5432/maps'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  locationUrl: env('LOCATION_URL', 'http://localhost:3004'),

  places: { cacheTtlSeconds: num('PLACES_CACHE_TTL', 120), maxRadius: num('PLACES_MAX_RADIUS', 20_000) },
  routing: {
    cacheTtlSeconds: num('ROUTE_CACHE_TTL', 60),
    trafficRefreshMs: num('TRAFFIC_REFRESH_MS', 2000),
    trafficMaxAgeMs: num('TRAFFIC_MAX_AGE_MS', 10 * 60_000), // older observations -> free-flow speed
    offRouteMeters: num('OFF_ROUTE_METERS', 40),
    trafficRecheckMs: num('TRAFFIC_RECHECK_MS', 15_000),
  },
  gps: {
    maxAccuracyMeters: num('GPS_MAX_ACCURACY', 50),
    maxSpeedKmh: num('GPS_MAX_SPEED_KMH', 180), // faster implied jump = GPS glitch
  },
  traffic: { flushMs: num('TRAFFIC_FLUSH_MS', 2000), ewmaAlpha: num('TRAFFIC_EWMA_ALPHA', 0.3) },
};
