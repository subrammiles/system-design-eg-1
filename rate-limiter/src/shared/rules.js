// Rate-limit rules: WHICH requests are limited, by WHAT key, with WHICH algorithm.
//
// Rules live in Redis (`rl:rules`) so an operator can change a limit once and every gateway
// picks it up within a second, without a deploy. Every rule that matches a request is checked,
// and the request is rejected if ANY of them says no (e.g. a per-client limit AND a global one).

export const DEFAULT_RULES = [
  // One endpoint per algorithm, with the same limit (5 per 2 s), so the demo can compare them.
  { id: 'fixed', match: { pathPrefix: '/api/fixed' }, key: 'client', algorithm: 'fixed_window', limit: 5, windowMs: 2000 },
  { id: 'sliding-log', match: { pathPrefix: '/api/sliding-log' }, key: 'client', algorithm: 'sliding_log', limit: 5, windowMs: 2000 },
  { id: 'sliding-counter', match: { pathPrefix: '/api/sliding-counter' }, key: 'client', algorithm: 'sliding_counter', limit: 5, windowMs: 2000 },
  { id: 'token-bucket', match: { pathPrefix: '/api/token-bucket' }, key: 'client', algorithm: 'token_bucket', capacity: 5, refillPerSec: 2 },

  // Brute-force protection: per IP, strict and exact.
  { id: 'login', match: { method: 'POST', pathPrefix: '/api/login' }, key: 'ip', algorithm: 'sliding_log', limit: 3, windowMs: 30000 },

  // Per-customer limits by pricing tier, keyed by API key.
  {
    id: 'orders', match: { pathPrefix: '/api/orders' }, key: 'apiKey',
    tiers: {
      free: { algorithm: 'token_bucket', capacity: 5, refillPerSec: 0.5 },
      pro: { algorithm: 'token_bucket', capacity: 50, refillPerSec: 10 },
    },
  },

  // Global ceiling that protects the backend no matter how many clients there are.
  { id: 'global', match: { pathPrefix: '/api/' }, key: 'global', algorithm: 'sliding_counter', limit: 2000, windowMs: 1000 },
];

export const DEFAULT_API_KEYS = { 'key-free-alice': 'free', 'key-pro-acme': 'pro' };

const ALGORITHMS = new Set(['fixed_window', 'sliding_log', 'sliding_counter', 'token_bucket']);

/** Throws if a rule set is malformed: a bad rule pushed by an admin must not take the gateway down. */
export function validateRules(rules) {
  if (!Array.isArray(rules) || !rules.length) throw new Error('rules must be a non-empty array');
  const ids = new Set();
  for (const r of rules) {
    if (!r.id || ids.has(r.id)) throw new Error(`rule id missing or duplicated: ${r.id}`);
    ids.add(r.id);
    if (!r.match?.pathPrefix?.startsWith('/')) throw new Error(`rule ${r.id}: match.pathPrefix must start with /`);
    if (!['ip', 'apiKey', 'client', 'global'].includes(r.key)) throw new Error(`rule ${r.id}: bad key ${r.key}`);
    for (const p of r.tiers ? Object.values(r.tiers) : [r]) {
      if (!ALGORITHMS.has(p.algorithm)) throw new Error(`rule ${r.id}: unknown algorithm ${p.algorithm}`);
      if (p.algorithm === 'token_bucket' ? !(p.capacity > 0 && p.refillPerSec > 0) : !(p.limit > 0 && p.windowMs > 0)) {
        throw new Error(`rule ${r.id}: limit/window (or capacity/refillPerSec) must be positive`);
      }
    }
  }
  return rules;
}

/** All rules that apply to this request. */
export function matchRules(rules, { method, path }) {
  return rules.filter((r) => path.startsWith(r.match.pathPrefix) && (!r.match.method || r.match.method === method));
}

/**
 * Who is being limited. Unknown or missing API keys count as the free tier, keyed by IP.
 * Returns { clientKey, tier, policy } where policy holds the algorithm parameters.
 */
export function resolve(rule, { ip, apiKey }, apiKeys) {
  const tier = apiKey && apiKeys[apiKey] ? apiKeys[apiKey] : 'free';
  const knownKey = apiKey && apiKeys[apiKey] ? apiKey : null;
  const clientKey = {
    ip: `ip:${ip}`,
    apiKey: knownKey ? `key:${knownKey}` : `ip:${ip}`,
    client: knownKey ? `key:${knownKey}` : `ip:${ip}`,
    global: 'all',
  }[rule.key];
  const policy = rule.tiers ? (rule.tiers[tier] ?? rule.tiers.free) : rule;
  return { clientKey, tier: rule.tiers ? tier : 'all', policy };
}

/** Value for the IETF RateLimit-Policy header, e.g. "5;w=2". */
export function policyHeader(p) {
  return p.algorithm === 'token_bucket'
    ? `${p.capacity};w=${Math.ceil(p.capacity / p.refillPerSec)}`
    : `${p.limit};w=${Math.ceil(p.windowMs / 1000)}`;
}
