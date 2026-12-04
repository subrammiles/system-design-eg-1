// Circuit breaker per provider, shared by every worker through Redis.
//
//   closed --(N consecutive failures)--> open --(after OPEN_MS, the key expires)--> closed
//
// While a provider's circuit is open, workers don't call it at all: they go straight to the
// fallback provider instead of paying a timeout on every message. Keeping the state in Redis
// means one worker's failures protect all the others.
import { config } from './clients.js';

export const isOpen = async (redis, provider) => (await redis.exists(`circuit:${provider}`)) === 1;

export async function recordFailure(redis, provider) {
  const [[, n]] = await redis.multi().incr(`cfail:${provider}`).pexpire(`cfail:${provider}`, 30_000).exec();
  if (n >= config.circuitThreshold) {
    await redis.multi().set(`circuit:${provider}`, Date.now(), 'PX', config.circuitOpenMs).del(`cfail:${provider}`).exec();
    console.log(`[circuit] ${provider} OPEN for ${config.circuitOpenMs} ms after ${n} consecutive failures`);
  }
}

export const recordSuccess = (redis, provider) => redis.del(`cfail:${provider}`);

export async function openCircuits(redis) {
  const keys = await redis.keys('circuit:*'); // fine for a handful of providers
  return keys.map((k) => k.slice('circuit:'.length)).sort();
}
