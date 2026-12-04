# Notification System

Runnable implementation of the "design a notification system" problem. Other services ask it
to notify a user ("order shipped", "password reset", "flash sale"). It decides **whether, when,
where and how** to deliver: email, SMS, push and an in-app inbox. It does that reliably, at most once from the user's
point of view, and without letting a marketing blast delay an urgent code.

- **Stack:** Node.js 22 + Express, PostgreSQL (system of record), Redis (streams, delayed set,
  circuit breakers, frequency caps, pub/sub)
- **Scale target:** 10M notifications/day (~120/s average, bursts of 1M+ from a campaign), security
  messages delivered in seconds even during a campaign

## Architecture

```
 order-svc ─┐   POST /notifications            ┌───────────────────────────────────────────────┐
 auth-svc  ─┼─► (Idempotency-Key) ──► api ────►│ Postgres: requests (unique key) + deliveries  │
 marketing ─┘   POST /campaigns ─┐    │        │  (one row per channel = state machine)        │
                                 │    │ plan:  └───────────────────────────────────────────────┘
                                 │    │ prefs, quiet hours, frequency cap, template
                     scheduler ◄─┘    ▼
               (fan-out 500/batch)  Redis streams, one per channel x lane:
                                      q:email:critical  q:email:normal  q:email:bulk   q:sms:...  q:push:...  q:inapp:...
               delayed ZSET ──────►       │  (strict priority: critical > normal > bulk)
               (quiet hours, retries)     ▼
                                   worker-1, worker-2 (consumer group)
                                      │  claim -> provider (circuit breaker, failover) -> sent / retry / DLQ
                                      ▼
                          providers: email-a | email-b   sms-a | sms-b   push-a      inapp -> inbox table + SSE
```

| Design component | Code |
|---|---|
| Rules: channels, opt-out, quiet hours in the user's time zone, lanes, templates, backoff | [src/shared/plan.js](src/shared/plan.js) |
| Create: idempotency, frequency cap, transactional insert, enqueue | [src/shared/notify.js](src/shared/notify.js) |
| Shared circuit breaker (Redis) | [src/shared/circuit.js](src/shared/circuit.js) |
| API: send, status, campaigns, preferences, inbox + SSE, DLQ redrive | [src/api/server.js](src/api/server.js) |
| Worker: priority lanes, claim, failover, timeout handling, retries, crash recovery | [src/worker/worker.js](src/worker/worker.js) |
| Scheduler: release delayed, campaign fan-out, lost-work sweeper | [src/scheduler/scheduler.js](src/scheduler/scheduler.js) |
| Mock providers with failure modes and per-provider dedupe | [src/providers/server.js](src/providers/server.js) |
| Schema | [scripts/schema.sql](scripts/schema.sql) |

## Key design decisions

**Accept fast, deliver asynchronously.** The API only validates, decides and writes rows. It
answers `202 Accepted` with a request id, and workers do the slow, failure-prone part (calling
providers). Callers poll `GET /notifications/:id`, or don't care. A slow SMS vendor never slows down the order service.

**Idempotency at the edge.** Every `POST /notifications` needs an `Idempotency-Key`, which is
stored with a UNIQUE constraint in the same transaction as the deliveries. If the order service
times out and retries, it gets the original request back (`200`, `duplicate: true`) and nothing is sent twice. The same key with a
*different* body is a caller bug, so it gets `422`. Campaigns use the key `campaign:{id}:{user}`, so a
fan-out that crashes halfway can simply restart.

**The deliveries table is both state machine and outbox.** One row per (request, channel):
`queued → sending → sent`, plus `scheduled`, `retrying`, `skipped` (with a reason) and `failed`.
Rows are committed *before* anything is put on a stream. If the process dies between the commit and
the `XADD`, the scheduler's sweeper finds deliveries that have been `queued` too long and re-enqueues them. Stream entries can
therefore be duplicated, so workers **claim** with a conditional
`UPDATE ... WHERE status IN ('queued','scheduled','retrying') RETURNING`, and only one claim wins.

**Decide before sending: preferences, quiet hours, caps.** Per channel:
no address → skip; opted out of this category on this channel → skip. Within quiet hours *in the
user's own time zone* (22:00–07:00 wraps midnight) → `scheduled` until they end. Marketing is
capped at N per user per day with an atomic Redis counter. **Security** messages (OTP, password
reset) ignore opt-outs and quiet hours, and can't be turned off: a user who asked for a code wants it now.

**Priority lanes, not one queue.** Each channel has three streams. Workers read `critical`, then
`normal`, and touch `bulk` only when both are empty. In the demo, a password reset is delivered in
a few hundred ms while 900+ campaign emails are queued ahead of it. With one FIFO queue it would wait for all of them.
Strict priority can starve `bulk`. That's intended here; weighted fair queuing is the alternative.

**Two kinds of provider failure, handled differently.** This is the most important part.

| Failure | What it means | What the worker does |
|---|---|---|
| **Rejected** (503, connection refused) | The provider did *not* send it | Fail over to the next provider **now** |
| **Timeout** | It *may* have sent it | Retry **the same provider** later with the **same Idempotency-Key**; it deduplicates |

Failing over after a timeout is how users get two password reset emails, because email-b has never seen
email-a's key. The demo makes email-a accept a message but answer late. The worker retries email-a,
which answers "duplicate", and the user has exactly one email.

**Circuit breaker, shared through Redis.** 3 consecutive failures open a provider's circuit for a
few seconds, and every worker then skips it and goes straight to the backup. It isn't per worker, because each
of 50 workers would otherwise learn about the outage on its own. In the demo, email-a is called 3 times during an outage,
not 8, and all 8 emails arrive on the first attempt via email-b.

**Retries: exponential backoff with jitter, then a dead-letter queue.** Attempt *n* waits
`base × 2^(n-1)`, randomised between half and full. Jitter stops thousands of failed messages from all retrying in the
same millisecond. Waiting deliveries sit in a Redis sorted set scored by due time. The scheduler
moves due ones to their stream with one Lua script (atomic, so running several schedulers is safe). After `MAX_ATTEMPTS`
the delivery becomes `failed`, which *is* the DLQ (`GET /admin/dlq`). An operator redrives it once the cause is fixed.

**Crash recovery.** Stream entries stay *pending* until the worker acknowledges them after
updating the database. If a worker dies, the others `XAUTOCLAIM` its entries after 30 s idle. A
delivery stuck in `sending` for 30 s may be reclaimed and resent, and the provider-side
idempotency key makes that safe. (Tried by hand: `docker compose kill worker-1` in the middle of a
campaign. All 3,800 deliveries still completed, ~40 s later.)

**In-app inbox + real time.** The `inapp` channel writes to an `inbox` table, the source of truth that survives
reconnects, and publishes to `inbox:{user}`. An API instance holding that user's Server-Sent Events
connection relays it. If the user is offline, they fetch the inbox when they come back.

## Run it

```bash
docker compose up -d --build     # api :3501, mock providers :3502, postgres :5461, redis :6412, 2 workers, scheduler
npm install && npm test          # rules: opt-out, quiet hours across time zones and midnight, lanes, backoff
npm run demo                     # end-to-end, every step asserts (~40 s, re-runnable)
docker compose down -v
```

Try it by hand:
```bash
curl -X POST localhost:3501/users -H 'content-type: application/json' \
  -d '{"id":"me","name":"Me","email":"me@example.com","phone":"+15550001","tz":"Europe/London"}'
curl -X POST localhost:3501/notifications -H 'content-type: application/json' -H 'Idempotency-Key: k1' \
  -d '{"userId":"me","template":"otp","data":{"code":"123456"}}'
curl localhost:3501/notifications/<requestId>
curl -X POST localhost:3502/admin/providers/sms-a -H 'content-type: application/json' -d '{"mode":"fail"}'
curl localhost:3501/admin/stats
```

## Scaling notes

- **Kafka instead of Redis streams** at real volume: partitions per channel × lane, consumer
  groups per channel, retention for replay. The design stays the same.
- **Campaign fan-out** of 50M users: split the segment into ranges and fan them out in parallel. Throttle so
  you don't flood the providers (SMS vendors enforce per-second limits), and schedule by time zone ("9 a.m. local").
- **Per-provider rate limits:** a token bucket per provider in front of the send (see [../rate-limiter](../rate-limiter)).
- **Deliveries table growth:** partition by day and drop old partitions. Keep the status history
  in a warehouse for analytics (delivery, open and click rates from provider webhooks).
- **SSE connections:** one Redis subscription per connection here. At scale, one subscription per
  API instance, routing to local connections, or a dedicated connection gateway.

## Not implemented / simplifications

- **Provider webhooks** (delivered, bounced, opened, unsubscribed). Bounces should disable an
  address, and an unsubscribe link should write a preference.
- **Permanent vs transient errors.** A 4xx such as an invalid number should fail at once, not retry.
- **Digests / batching** ("5 people liked your post") and **dedupe of near-identical notifications**.
- **Half-open circuit state**: here the circuit simply closes after the timeout. A real breaker lets one trial request through first.
- Templates are plain `{{var}}` substitution with no localization, versioning or HTML email.
