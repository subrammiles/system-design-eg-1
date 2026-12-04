// Central configuration. Every value can be overridden with an env var.
const env = (k, d) => process.env[k] ?? d;

export const config = {
  port: Number(env('PORT', 3000)),
  instance: env('INSTANCE', 'gateway-local'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6410'),
  backendUrl: env('BACKEND_URL', 'http://localhost:4000'),
  // How long the limiter waits for Redis before giving up on it for this request.
  redisTimeoutMs: Number(env('REDIS_TIMEOUT_MS', 50)),
  // On Redis failure each instance enforces limit / GATEWAY_COUNT locally (approximate global limit).
  gatewayCount: Number(env('GATEWAY_COUNT', 1)),
  // Rules are re-read from Redis this often, so an admin change reaches every gateway.
  rulesRefreshMs: Number(env('RULES_REFRESH_MS', 1000)),
};
