// Distributed limiter: runs the Lua scripts in Redis, and degrades gracefully when Redis is down.
//
// Failure policy is a product decision, not a technical one:
//   fail-open   allow traffic when the limiter can't decide (availability first). Used here.
//   fail-closed reject traffic (protection first): right for e.g. a login or payment endpoint.
// Instead of allowing EVERYTHING, this limiter falls back to an in-process limiter per gateway,
// with the limit split between gateways (limit / GATEWAY_COUNT). The global limit becomes
// approximate, but the backend stays protected.
import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { localLimiterFor } from './algorithms.js';
import { FIXED_WINDOW, SLIDING_COUNTER, SLIDING_LOG, TOKEN_BUCKET } from './lua.js';

export function createRedis(url, timeoutMs) {
  const redis = new Redis(url, {
    commandTimeout: timeoutMs, // never let a slow Redis slow down every API request
    maxRetriesPerRequest: 0,
    enableOfflineQueue: false, // fail fast while disconnected, instead of queueing requests
    retryStrategy: (n) => Math.min(n * 200, 2000), // keep reconnecting in the background
  });
  redis.on('error', () => {}); // logged by the caller once per state change, not per request
  // EVALSHA under the hood: the script body is sent once, then referenced by its hash.
  redis.defineCommand('rlFixed', { numberOfKeys: 1, lua: FIXED_WINDOW });
  redis.defineCommand('rlLog', { numberOfKeys: 1, lua: SLIDING_LOG });
  redis.defineCommand('rlCounter', { numberOfKeys: 1, lua: SLIDING_COUNTER });
  redis.defineCommand('rlBucket', { numberOfKeys: 1, lua: TOKEN_BUCKET });
  return redis;
}

export class Limiter {
  constructor({ redis, gatewayCount = 1, log = console }) {
    this.redis = redis;
    this.share = 1 / Math.max(1, gatewayCount);
    this.local = new Map(); // `${rule}:${tier}` -> local limiter (fallback only)
    this.mode = 'redis';
    this.log = log;
  }

  async check(ruleId, tier, policy, clientKey) {
    const key = `rl:${ruleId}:${tier}:${clientKey}`;
    try {
      const [allowed, remaining, retryAfterMs, resetMs] = await this.runScript(policy, key);
      this.setMode('redis');
      const limit = policy.algorithm === 'token_bucket' ? policy.capacity : policy.limit;
      return { allowed: allowed === 1, remaining, limit, retryAfterMs, resetMs, mode: 'redis' };
    } catch (err) {
      this.setMode('local-fallback', err.message);
      const id = `${ruleId}:${tier}`;
      if (!this.local.has(id)) this.local.set(id, localLimiterFor(policy, this.share));
      return { ...this.local.get(id).check(key), mode: 'local-fallback' };
    }
  }

  runScript(p, key) {
    switch (p.algorithm) {
      case 'fixed_window': return this.redis.rlFixed(key, p.limit, p.windowMs);
      case 'sliding_log': return this.redis.rlLog(key, p.limit, p.windowMs, randomUUID());
      case 'sliding_counter': return this.redis.rlCounter(key, p.limit, p.windowMs);
      case 'token_bucket': return this.redis.rlBucket(key, p.capacity, p.refillPerSec);
      default: throw new Error(`unknown algorithm ${p.algorithm}`);
    }
  }

  setMode(mode, reason) {
    if (mode === this.mode) return;
    this.mode = mode;
    if (mode === 'redis') {
      this.local.clear(); // local counts are meaningless once the shared ones are back
      this.log.log('[limiter] Redis is back: shared limits restored');
    } else {
      this.log.warn(`[limiter] Redis unavailable (${reason}): falling back to local limits (x${this.share.toFixed(2)} each)`);
    }
  }
}
