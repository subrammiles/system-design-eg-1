// The same four algorithms as Redis Lua scripts.
//
// Why Lua: "read the count, decide, write the count" must be ONE atomic step. With separate
// GET + INCR calls, two gateways can both read 4 (limit 5), both allow, and both write 5:
// a race that lets traffic through. Redis runs a script to completion before any other command.
//
// Why redis.call('TIME'): every gateway uses Redis's clock, not its own. Gateways with skewed
// clocks would otherwise disagree about which window a request belongs to.
//
// Every script returns { allowed (0/1), remaining, retryAfterMs, resetMs }.

const NOW = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
`;

// KEYS[1] key prefix | ARGV: limit, windowMs
export const FIXED_WINDOW = `${NOW}
local limit, window = tonumber(ARGV[1]), tonumber(ARGV[2])
local start = now - (now % window)
local key = KEYS[1] .. ':' .. start
local reset = start + window - now
local count = tonumber(redis.call('GET', key) or '0')
if count >= limit then return {0, 0, reset, reset} end
count = redis.call('INCR', key)
if count == 1 then redis.call('PEXPIRE', key, window) end
return {1, limit - count, 0, reset}
`;

// KEYS[1] zset | ARGV: limit, windowMs, unique member id
export const SLIDING_LOG = `${NOW}
local limit, window = tonumber(ARGV[1]), tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local n = redis.call('ZCARD', KEYS[1])
if n >= limit then
  local oldest = tonumber(redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2])
  local wait = oldest + window - now
  return {0, 0, wait, wait}
end
redis.call('ZADD', KEYS[1], now, now .. '-' .. ARGV[3])
redis.call('PEXPIRE', KEYS[1], window)
local oldest = tonumber(redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2])
return {1, limit - n - 1, 0, oldest + window - now}
`;

// KEYS[1] key prefix | ARGV: limit, windowMs
export const SLIDING_COUNTER = `${NOW}
local limit, window = tonumber(ARGV[1]), tonumber(ARGV[2])
local start = now - (now % window)
local currKey = KEYS[1] .. ':' .. start
local prevKey = KEYS[1] .. ':' .. (start - window)
local curr = tonumber(redis.call('GET', currKey) or '0')
local prev = tonumber(redis.call('GET', prevKey) or '0')
local estimated = prev * (1 - (now - start) / window) + curr
local reset = start + window - now
if estimated + 1 > limit then return {0, 0, reset, reset} end
redis.call('INCR', currKey)
redis.call('PEXPIRE', currKey, window * 2)
return {1, math.max(0, math.floor(limit - estimated - 1)), 0, reset}
`;

// KEYS[1] hash | ARGV: capacity, refillPerSec
export const TOKEN_BUCKET = `${NOW}
local capacity, rate = tonumber(ARGV[1]), tonumber(ARGV[2])
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1]) or capacity
local ts = tonumber(b[2]) or now
tokens = math.min(capacity, tokens + (now - ts) / 1000 * rate)
local allowed = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
-- An idle bucket is full again after capacity/rate seconds: no need to keep it longer.
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) + 1000)
local reset = math.ceil((capacity - tokens) / rate * 1000)
if allowed == 1 then return {1, math.floor(tokens), 0, reset} end
return {0, 0, math.ceil((1 - tokens) / rate * 1000), reset}
`;
