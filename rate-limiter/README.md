# Distributed Rate Limiter

Runnable implementation of the rate limiter design: limit how many requests each client can
make, **consistently across many API gateway instances**, without slowing the API down.

- **Stack:** Node.js 22 + Express, Redis (shared counters, Lua scripts)
- **Scale target:** 1M clients, 50K requests/s across 20+ gateway instances, < 1 ms added latency per request

## Architecture

```
                     ┌──────────────┐
 Client ─► LB ─┬────►│ gateway-1    │──┐                 ┌─────────┐
               │     │  rules cache │  ├─ allowed ──────►│ backend │
               └────►│ gateway-2    │──┘                 └─────────┘
                     └──────┬───────┘
                            │ EVALSHA (one atomic Lua script per check, Redis clock)
                            ▼
                      ┌───────────┐   rl:rules      rules JSON (hot reload, 1 s)
                      │   Redis   │   rl:apikeys    API key -> tier
                      └───────────┘   rl:{rule}:{tier}:{client}   counters / logs / buckets
```

| Design component | Code |
|---|---|
| The 4 algorithms (reference versions, local fallback) | [src/shared/algorithms.js](src/shared/algorithms.js) |
| The same algorithms as atomic Redis Lua scripts | [src/shared/lua.js](src/shared/lua.js) |
| Limiter: Redis + timeout + fail-open local fallback | [src/shared/limiter.js](src/shared/limiter.js) |
| Rules: matching, keys, tiers, validation | [src/shared/rules.js](src/shared/rules.js) |
| Gateway: middleware, headers, admin API, proxy | [src/gateway/server.js](src/gateway/server.js) |
| Protected backend (counts what reaches it) | [src/backend/server.js](src/backend/server.js) |

## Key design decisions

**Which algorithm?**

| Algorithm | Memory per client | Accuracy | Bursts | Use it for |
|---|---|---|---|---|
| Fixed window | 1 counter | Up to **2x** the limit at window edges | At edges | Simple quotas (per day) |
| Sliding log | 1 entry per request | Exact | No | Low limits where exactness matters (login: 3 / 30 s) |
| Sliding window counter | 2 counters | Approximate (assumes even traffic in the previous window) | Small | High-volume APIs: exact enough, O(1) memory |
| Token bucket | 2 numbers | Exact long-run rate | Up to capacity, **by design** | APIs that should allow short bursts (Stripe, AWS) |

The demo puts all four on the same limit (5 per 2 s). It then fires 10 requests across a window
boundary: the fixed window lets all 10 through, the sliding log only 5.

**Atomic check-and-update in Lua.** With separate `GET` then `INCR`, two gateways can both read
4 (limit 5), both allow, and both write 5. Redis runs a Lua script to completion before any
other command, so the read-decide-write is one step. The demo sends 60 concurrent requests from
one client through both gateways: exactly 5 get through. Scripts are loaded once and called by
hash (`EVALSHA`).

**One clock: Redis's.** Each script reads `redis.call('TIME')`. If gateways used their own
clocks, a few hundred ms of skew would put the same request in different windows on different gateways.

**What is the key?** `ip` for unauthenticated endpoints (login), the API key for customers, or
`global` for a ceiling that protects the backend. Unknown API keys fall back to the IP: otherwise
an attacker gets a fresh bucket by inventing a new key for each request. Every matching rule is
checked (e.g. `orders` + `global`). A request is rejected if any rule says no.

**Tell clients how to behave.** `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`,
`RateLimit-Policy` (IETF draft) on every response, and `Retry-After` on 429. Well-behaved clients
back off instead of hammering.

**Rules change without a deploy.** Rules are JSON in Redis. Each gateway caches them and refreshes
every second. `PUT /admin/rules` validates first: a malformed rule set is rejected with 400 and
never reaches the gateways.

**When Redis is down: fail open, but not wide open.** The limiter waits at most 50 ms for Redis
(`commandTimeout`) and never queues commands while disconnected. On failure each gateway switches
to an in-process limiter with `limit / GATEWAY_COUNT`: the global limit becomes approximate, but
the API stays up **and** the backend stays protected. When Redis returns, shared limits resume.
Fail-closed (reject everything) is the other valid choice, e.g. for a payment endpoint.

**Rejected requests cost the backend nothing.** The demo checks that the backend served exactly
as many requests as the gateways allowed.

## Run it

```bash
docker compose up -d --build     # redis, backend, gateway-1 (:3301), gateway-2 (:3302)
npm install && npm test          # algorithms (incl. a property test vs brute force), rules, tiers
npm run demo                     # end-to-end walkthrough, every step asserts (~25 s; stops/starts Redis)
docker compose down -v
```

Ports: gateway-1 `:3301`, gateway-2 `:3302`, backend `:3303` (for the demo's stats), Redis `:6410`.

Try it by hand:
```bash
for i in $(seq 1 7); do curl -s -o /dev/null -w "%{http_code} " localhost:3301/api/token-bucket; done; echo
curl -i -H 'X-API-Key: key-pro-acme' localhost:3302/api/orders      # pro tier headers
curl localhost:3301/admin/rules                                        # current rules
docker compose exec redis redis-cli --scan --pattern 'rl:*'            # what the limiter stores
```

## Scaling notes

- **Redis load.** One script call per rule per request: 50K req/s × 2 rules = 100K ops/s, which
  one Redis node handles. Beyond that, use **Redis Cluster**. All keys of one check share a client,
  so they land on one shard (use a hash tag such as `rl:{client}:…` if a script touches several keys).
- **Latency.** Keep Redis in the same zone as the gateways (~0.3 ms round trip). For very high
  rates, a gateway can take tokens in batches (e.g. 10 at a time) and spend them locally:
  fewer Redis calls, slightly less exact.
- **Multi-region.** Usually limit per region, with each region getting part of the global limit.
  A single global counter would put a cross-region round trip on every request.
- **Memory.** Sliding logs grow with the limit. A limit of 10K/min is 10K entries per client: use the
  sliding window counter there. Every key has a TTL, so idle clients cost nothing.

## Not implemented / simplifications

- **Where the limit is enforced.** Real systems also limit at the edge (CDN/WAF: per-IP, DDoS)
  and per service. This demo has one layer, at the gateway.
- **Leaky bucket** (a queue drained at a fixed rate) is not implemented. It smooths traffic
  instead of rejecting it, which fits outgoing calls to a rate-limited third-party API.
- **Trusting `X-Forwarded-For`.** The gateway takes the client IP from it, which is only safe
  behind a load balancer that overwrites it.
- **Fairness and queuing:** a 429 is returned immediately. Nothing is queued or prioritised.
