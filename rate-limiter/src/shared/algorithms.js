// The four classic rate-limiting algorithms, in plain JavaScript with an injectable clock.
//
// These are the reference versions: unit tests run against them, and the gateway uses them as a
// LOCAL fallback when Redis is unreachable. The distributed versions (src/shared/lua.js) are the
// same logic as Redis Lua scripts, so the check-and-update is atomic across all gateways.
//
// Every check() returns { allowed, remaining, limit, retryAfterMs, resetMs }.
//
//   algorithm          memory / key     accuracy                       bursts
//   fixed window       1 counter        up to 2x limit at window edges  yes, at edges
//   sliding log        1 entry/request  exact                           no
//   sliding counter    2 counters       approximate (assumes even rate) small
//   token bucket       2 numbers        exact long-run rate             up to capacity, by design

export class FixedWindow {
  constructor({ limit, windowMs }) {
    Object.assign(this, { limit, windowMs });
    this.windows = new Map(); // key -> { start, count }
  }

  check(key, now = Date.now()) {
    const start = now - (now % this.windowMs);
    let w = this.windows.get(key);
    if (!w || w.start !== start) w = { start, count: 0 };
    const resetMs = start + this.windowMs - now;
    if (w.count >= this.limit) {
      this.windows.set(key, w);
      return { allowed: false, remaining: 0, limit: this.limit, retryAfterMs: resetMs, resetMs };
    }
    w.count++;
    this.windows.set(key, w);
    return { allowed: true, remaining: this.limit - w.count, limit: this.limit, retryAfterMs: 0, resetMs };
  }
}

export class SlidingLog {
  constructor({ limit, windowMs }) {
    Object.assign(this, { limit, windowMs });
    this.logs = new Map(); // key -> sorted timestamps of ACCEPTED requests
  }

  check(key, now = Date.now()) {
    const log = (this.logs.get(key) ?? []).filter((t) => t > now - this.windowMs);
    this.logs.set(key, log);
    if (log.length >= this.limit) {
      const retryAfterMs = log[0] + this.windowMs - now; // when the oldest entry leaves the window
      return { allowed: false, remaining: 0, limit: this.limit, retryAfterMs, resetMs: retryAfterMs };
    }
    log.push(now);
    return { allowed: true, remaining: this.limit - log.length, limit: this.limit, retryAfterMs: 0, resetMs: log[0] + this.windowMs - now };
  }
}

export class SlidingWindowCounter {
  constructor({ limit, windowMs }) {
    Object.assign(this, { limit, windowMs });
    this.counts = new Map(); // `${key}:${windowStart}` -> count
  }

  check(key, now = Date.now()) {
    const start = now - (now % this.windowMs);
    const curr = this.counts.get(`${key}:${start}`) ?? 0;
    const prev = this.counts.get(`${key}:${start - this.windowMs}`) ?? 0;
    // Weight the previous window by how much of it still overlaps the sliding window.
    const weight = 1 - (now - start) / this.windowMs;
    const estimated = prev * weight + curr;
    const resetMs = start + this.windowMs - now;
    if (estimated + 1 > this.limit) {
      return { allowed: false, remaining: 0, limit: this.limit, retryAfterMs: Math.min(resetMs, this.windowMs), resetMs };
    }
    this.counts.set(`${key}:${start}`, curr + 1);
    return { allowed: true, remaining: Math.max(0, Math.floor(this.limit - estimated - 1)), limit: this.limit, retryAfterMs: 0, resetMs };
  }
}

export class TokenBucket {
  constructor({ capacity, refillPerSec }) {
    Object.assign(this, { capacity, refillPerSec });
    this.buckets = new Map(); // key -> { tokens, ts }
  }

  check(key, now = Date.now()) {
    const b = this.buckets.get(key) ?? { tokens: this.capacity, ts: now };
    b.tokens = Math.min(this.capacity, b.tokens + ((now - b.ts) / 1000) * this.refillPerSec);
    b.ts = now;
    this.buckets.set(key, b);
    const resetMs = Math.ceil(((this.capacity - b.tokens) / this.refillPerSec) * 1000);
    if (b.tokens < 1) {
      const retryAfterMs = Math.ceil(((1 - b.tokens) / this.refillPerSec) * 1000);
      return { allowed: false, remaining: 0, limit: this.capacity, retryAfterMs, resetMs };
    }
    b.tokens -= 1;
    return { allowed: true, remaining: Math.floor(b.tokens), limit: this.capacity, retryAfterMs: 0, resetMs };
  }
}

/** Build the local (in-process) limiter for a rule. `share` < 1 scales the limit down. */
export function localLimiterFor(rule, share = 1) {
  const scale = (n) => Math.max(1, Math.floor(n * share));
  switch (rule.algorithm) {
    case 'fixed_window': return new FixedWindow({ limit: scale(rule.limit), windowMs: rule.windowMs });
    case 'sliding_log': return new SlidingLog({ limit: scale(rule.limit), windowMs: rule.windowMs });
    case 'sliding_counter': return new SlidingWindowCounter({ limit: scale(rule.limit), windowMs: rule.windowMs });
    case 'token_bucket': return new TokenBucket({ capacity: scale(rule.capacity), refillPerSec: rule.refillPerSec * share });
    default: throw new Error(`unknown algorithm ${rule.algorithm}`);
  }
}
