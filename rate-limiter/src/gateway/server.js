// API gateway with distributed rate limiting.
//
//   /api/*            rate limited, then proxied to the backend
//   GET  /admin/rules  current rules        PUT /admin/rules  replace them (validated, hot reload)
//   GET  /health
//
// Response headers (IETF draft "RateLimit header fields" + common X- variants):
//   RateLimit-Limit, RateLimit-Remaining, RateLimit-Reset (s), RateLimit-Policy, Retry-After (s, on 429)
//   X-RateLimit-Reset-Ms (exact), X-RateLimit-Mode (redis | local-fallback), X-Gateway
import express from 'express';
import { config } from '../shared/config.js';
import { Limiter, createRedis } from '../shared/limiter.js';
import { DEFAULT_API_KEYS, DEFAULT_RULES, matchRules, policyHeader, resolve, validateRules } from '../shared/rules.js';

const redis = createRedis(config.redisUrl, config.redisTimeoutMs);
const limiter = new Limiter({ redis, gatewayCount: config.gatewayCount });

// Rules and API keys are cached in memory and refreshed from Redis every second.
// If Redis is down, the last known rules keep applying.
let rules = DEFAULT_RULES;
let apiKeys = DEFAULT_API_KEYS;
async function refreshRules() {
  try {
    await redis.set('rl:rules', JSON.stringify(DEFAULT_RULES), 'NX'); // first gateway seeds the defaults
    await redis.hset('rl:apikeys', DEFAULT_API_KEYS);
    const [raw, keys] = await Promise.all([redis.get('rl:rules'), redis.hgetall('rl:apikeys')]);
    rules = validateRules(JSON.parse(raw));
    apiKeys = keys;
  } catch { /* keep the last good rules */ }
}
setInterval(refreshRules, config.rulesRefreshMs).unref();
await refreshRules();

const app = express();
app.set('trust proxy', true); // req.ip from X-Forwarded-For (set by the load balancer in front)
app.disable('x-powered-by');

app.get('/health', (_req, res) => res.json({ status: 'ok', instance: config.instance, limiter: limiter.mode }));

app.get('/admin/rules', (_req, res) => res.json({ rules, apiKeys }));
app.put('/admin/rules', express.json(), async (req, res) => {
  try {
    validateRules(req.body?.rules);
    await redis.set('rl:rules', JSON.stringify(req.body.rules));
    await refreshRules();
    res.json({ ok: true, rules });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

// ---- rate limiting middleware ----
app.use('/api', async (req, res, next) => {
  res.set('X-Gateway', config.instance);
  const who = { ip: req.ip, apiKey: req.get('X-API-Key') };
  let tightest = null;
  for (const rule of matchRules(rules, { method: req.method, path: req.originalUrl })) {
    const { clientKey, tier, policy } = resolve(rule, who, apiKeys);
    const r = await limiter.check(rule.id, tier, policy, clientKey);
    if (!r.allowed) return reject(res, rule, policy, r);
    if (!tightest || r.remaining < tightest.r.remaining) tightest = { rule, policy, r };
  }
  if (tightest) setHeaders(res, tightest.policy, tightest.r);
  next();
});

function setHeaders(res, policy, r) {
  res.set({
    'RateLimit-Limit': String(r.limit),
    'RateLimit-Remaining': String(r.remaining),
    'RateLimit-Reset': String(Math.ceil(r.resetMs / 1000)),
    'RateLimit-Policy': policyHeader(policy),
    'X-RateLimit-Reset-Ms': String(r.resetMs),
    'X-RateLimit-Mode': r.mode,
  });
}

function reject(res, rule, policy, r) {
  setHeaders(res, policy, r);
  const retryAfter = Math.max(1, Math.ceil(r.retryAfterMs / 1000));
  res.set('Retry-After', String(retryAfter));
  res.status(429).json({ error: 'Too Many Requests', rule: rule.id, retryAfterMs: r.retryAfterMs });
}

// ---- proxy to the backend (only requests that passed every limit get here) ----
app.use('/api', express.raw({ type: '*/*', limit: '1mb' }), async (req, res) => {
  try {
    const upstream = await fetch(`${config.backendUrl}${req.originalUrl}`, {
      method: req.method,
      headers: { 'content-type': req.get('content-type') ?? 'application/json', 'x-forwarded-for': req.ip },
      body: ['GET', 'HEAD'].includes(req.method) || !req.body?.length ? undefined : req.body,
      signal: AbortSignal.timeout(5000),
    });
    res.status(upstream.status).type(upstream.headers.get('content-type') ?? 'json').send(Buffer.from(await upstream.arrayBuffer()));
  } catch (err) {
    res.status(502).json({ error: 'backend unavailable', detail: err.message });
  }
});

app.listen(config.port, () => console.log(`[${config.instance}] listening on :${config.port}`));
