# System Design by Example — Part 1

Fourteen classic system-design interview problems, each built as a **small, runnable system**:
real databases, queues and caches in Docker, services in Node.js, and an end-to-end demo
that asserts every behaviour the design promises.

Read the design, then run it, break it, and read the code that makes it work.
Part 2 (Netflix, YouTube, Twitter, Instagram, Facebook, LinkedIn, Amazon, Zoom, Poker, Ticketmaster, Dropbox) is in
[system-design-eg-2](../system-design-eg-2).

## Projects

| # | Project | What it teaches | Stack | Demo |
|---|---|---|---|---|
| 1 | [URL Shortener](url-shortener) | ID generation (range allocation + Base62), read-heavy caching (L1 + Redis), dedupe, async analytics, rate limiting | DynamoDB, Redis Streams | ~20 s |
| 2 | [Splitwise](splitwise) | Ledger-first design, integer money, debt simplification, idempotency, reconciliation | Postgres, Redis | ~30 s |
| 3 | [Flight Booking](flight-booking) | Eventually consistent search vs strongly consistent booking, seat locks, saga with compensation, circuit breaker | Postgres, Redis | ~1 min |
| 4 | [Web Crawler](web-crawler) | URL frontier, politeness, robots.txt, URL + content dedupe (SHA-256, SimHash), adaptive recrawl | Redis, DynamoDB, S3 | ~2 min |
| 5 | [Messaging (WhatsApp)](messaging) | WebSocket gateways, ordered + idempotent messages, transactional outbox → Kafka, receipts, presence | Postgres, Cassandra, Kafka, Redis, S3 | ~1 min |
| 6 | [Google Docs](google-docs) | Operational Transformation, single owner per doc, snapshots, failover with epoch fencing | Postgres, Redis | ~1 min |
| 7 | [Email (Gmail)](email) | Two providers over real SMTP, MX lookup, SPF/DKIM/DMARC, mailbox index, retries & bounces | Postgres, Redis, S3, CoreDNS | ~1 min |
| 8 | [Google Maps](google-maps) | Geohash near-me search, A* vs Dijkstra routing, map matching, live traffic, map tiles behind a CDN | Postgres, Redis | ~2 min |
| 9 | [Uber](uber) | Redis GEO hot path, dispatch partitioned by cell, ETAs on a road graph, surge pricing, payment saga | Postgres, Cassandra, Kafka, Redis | ~2.5 min |
| 10 | [DoorDash](doordash) | CQRS discovery, order saga, two-stage courier dispatch on an H3 grid, batching, location pipeline | Postgres, Kafka, Redis, Elasticsearch, ClickHouse | ~3.5 min |
| 11 | [Rate Limiter](rate-limiter) | Fixed window, sliding log, sliding window counter, token bucket as atomic Redis Lua scripts; shared limits across gateways; fail-open fallback; hot-reloaded rules | Redis | ~25 s |
| 12 | [Key-Value Store](key-value-store) | Dynamo: consistent hashing with virtual nodes, N/R/W quorums, sloppy quorum + hinted handoff, vector clocks and siblings, read repair, append-only log | none (each node is the database) | ~1.5 min |
| 13 | [Typeahead](typeahead) | Query log → stream roll-up → time-decayed ranking → trie with top-K per node, versioned snapshots hot-swapped with zero errors, personalization, CDN caching | Postgres, Redis Streams | ~40 s |
| 14 | [Notification System](notification-system) | Idempotent API, preferences / quiet hours / frequency caps, priority lanes, retries with backoff + DLQ, provider failover with a shared circuit breaker, campaign fan-out, in-app inbox over SSE | Postgres, Redis Streams | ~40 s |

The order above is a suggested **learning path**: each project adds a few new ideas on top of
the previous ones. Projects 1–4 are mostly one datastore plus Redis. From 5 onward you meet
Kafka, multiple datastores and real-time WebSockets. Projects 11–14 are the classic *building-block*
questions (often asked on their own, and used inside every bigger design): do them any time after project 1.

## How to study one project

1. **Read the README top to bottom.** Every project README has the same shape:
   *Architecture* (diagram) → *Key design decisions* (the "why", with trade-offs) →
   *Data model* → *Run it* → *Scaling notes* → *Bugs found while building it* (where present) → *Not implemented / simplifications*.
2. **Run the unit tests** (no Docker needed). They cover the pure logic: algorithms, state machines, pricing rules.
3. **Start the stack and run the demo.** The demo is a narrated script that walks through the design and asserts each step.
4. **Follow one request through the code.** The *Architecture* table in each README links every component to its file.
5. **Break something.** Kill a container mid-demo (`docker compose kill <service>`), turn off a worker, push 10× the load, and see which guarantee holds and which degrades.
6. **Answer the interview questions yourself**, then compare with *Key design decisions*: Why this database? What happens at 10× traffic? What's the failure mode?

## Running a project

Requirements: **Docker** (with Compose v2), **Node.js 22+**. The video/media projects in Part 2 also need **ffmpeg**.

```bash
cd url-shortener
npm install && npm test          # unit tests, no infrastructure needed
docker compose up -d --build     # databases, queues and all services
npm run demo                     # end-to-end walkthrough; every step asserts
docker compose logs -f <service> # watch what the services are doing
docker compose down -v           # stop and delete all data
```

- **Run one project at a time.** They all publish the default ports (5432, 6379, 3000, …).
  If something else on your machine already uses a port, each README shows the env var to move it,
  e.g. `PG_HOST_PORT=5437 docker compose up -d --build`.
- **Give slow stacks time.** Cassandra, Elasticsearch and Kafka take 30–90 s to become ready.
  If a demo fails right after `up`, wait a minute and run it again. The demos are re-runnable.
- **Memory.** The largest stacks (DoorDash, Uber, Messaging, Netflix) want ~6 GB free for Docker.

## Concept index

Where to find each pattern in working code. Interviewers ask about these by name.

| Concept | Where it is implemented |
|---|---|
| **Unique ID generation** | Range allocation + Base62: [url-shortener/src/shared/idGenerator.js](url-shortener/src/shared/idGenerator.js) · Snowflake: [Part 2 twitter](../system-design-eg-2/twitter) |
| **Caching (multi-level, stampede protection, negative caching)** | [url-shortener/src/shared/cache.js](url-shortener/src/shared/cache.js), [flight-booking/src/shared/inventoryCache.js](flight-booking/src/shared/inventoryCache.js) |
| **Rate limiting** | All four algorithms: [rate-limiter/src/shared/lua.js](rate-limiter/src/shared/lua.js) · [url-shortener/src/shared/rateLimiter.js](url-shortener/src/shared/rateLimiter.js), [messaging/src/gateway/server.js](messaging/src/gateway/server.js) |
| **Idempotency keys** | [splitwise](splitwise), [flight-booking](flight-booking), [messaging](messaging), [url-shortener/src/url-service/server.js](url-shortener/src/url-service/server.js), [notification-system/src/shared/notify.js](notification-system/src/shared/notify.js) (API + provider side) |
| **Transactional outbox** | [messaging/src/outbox-publisher/worker.js](messaging/src/outbox-publisher/worker.js), [splitwise/src/workers/outboxPublisher.js](splitwise/src/workers/outboxPublisher.js), [doordash](doordash), [uber](uber) |
| **Saga with compensation** | [flight-booking/src/booking/bookingService.js](flight-booking/src/booking/bookingService.js), [doordash/src/workers/orders.js](doordash/src/workers/orders.js), [uber](uber) (payments) |
| **Locking: pessimistic, optimistic, distributed** | [flight-booking](flight-booking) (Redis seat locks + version column), [splitwise](splitwise), [doordash](doordash) |
| **Leases and fencing tokens** | [google-docs/src/server/repo.js](google-docs/src/server/repo.js) (owner epoch), [web-crawler](web-crawler) (in-flight leases), [typeahead/src/aggregator/worker.js](typeahead/src/aggregator/worker.js) (leader lease) |
| **Circuit breaker** | [flight-booking/src/domain/circuitBreaker.js](flight-booking/src/domain/circuitBreaker.js), shared via Redis: [notification-system/src/shared/circuit.js](notification-system/src/shared/circuit.js) |
| **Retries, backoff with jitter, dead-letter queue, priority queues** | [notification-system/src/worker/worker.js](notification-system/src/worker/worker.js), [notification-system/src/scheduler/scheduler.js](notification-system/src/scheduler/scheduler.js) |
| **Consistent hashing, quorums, vector clocks, hinted handoff** | [key-value-store/src/shared/ring.js](key-value-store/src/shared/ring.js), [vclock.js](key-value-store/src/shared/vclock.js), [src/node/server.js](key-value-store/src/node/server.js) |
| **Storage engines (append-only log, compaction, tombstones)** | [key-value-store/src/node/storage.js](key-value-store/src/node/storage.js) |
| **Tries, top-K, offline build + hot swap** | [typeahead/src/shared/trie.js](typeahead/src/shared/trie.js), [typeahead/src/suggest/server.js](typeahead/src/suggest/server.js) |
| **Geospatial indexing** | Geohash: [google-maps/src/shared/geo.js](google-maps/src/shared/geo.js) · Redis GEO: [uber](uber) · H3 hexagons: [doordash/src/shared/geo.js](doordash/src/shared/geo.js) |
| **Graph algorithms (A*, Dijkstra)** | [google-maps/src/shared/graph.js](google-maps/src/shared/graph.js) |
| **Real-time over WebSockets** | [messaging/src/gateway/server.js](messaging/src/gateway/server.js), [uber/src/ws-gateway/server.js](uber/src/ws-gateway/server.js), [google-docs](google-docs) |
| **Collaborative editing (OT)** | [google-docs/src/ot/textOperation.js](google-docs/src/ot/textOperation.js), [otServer.js](google-docs/src/ot/otServer.js), [otClient.js](google-docs/src/ot/otClient.js) |
| **Message queues / streams, consumer groups, at-least-once** | Kafka: [messaging](messaging), [uber](uber), [doordash](doordash) · Redis Streams: [url-shortener/src/analytics-worker/worker.js](url-shortener/src/analytics-worker/worker.js), [web-crawler](web-crawler) |
| **CQRS / read models** | [doordash/src/workers/indexer.js](doordash/src/workers/indexer.js), [splitwise/src/workers/balanceProjector.js](splitwise/src/workers/balanceProjector.js) |
| **Ledgers and money** | [splitwise](splitwise) (integer cents, debt simplification: [src/domain/simplify.js](splitwise/src/domain/simplify.js)) |
| **Probabilistic data structures** | Bloom filter: [web-crawler/src/shared/discovery.js](web-crawler/src/shared/discovery.js) · HyperLogLog: [url-shortener](url-shortener) · SimHash: [web-crawler/src/shared/simhash.js](web-crawler/src/shared/simhash.js) |
| **Partitioning / sharding** | [uber/src/dispatch/worker.js](uber/src/dispatch/worker.js) (by geo cell), [web-crawler/src/shared/frontier.js](web-crawler/src/shared/frontier.js) (by host), [key-value-store](key-value-store) (consistent-hash ring) |
| **Federation between systems** | [email](email) (two providers, real SMTP, DNS MX records) |

## Interview framework

A repeatable way to answer any design question. Each project README is written in this order.

1. **Requirements.** Functional (what it does) and non-functional (latency, availability, consistency, scale).
2. **Estimates.** Requests/s, storage per year, read:write ratio. These decide the database and the caching strategy.
3. **API.** The handful of endpoints or events the system exposes.
4. **Data model.** Entities, access patterns, and the store that fits them (SQL for transactions, wide-column for time-series, Redis for hot data).
5. **High-level design.** Boxes and arrows: clients, gateway, services, stores, queues.
6. **Deep dives.** The 2–3 hard parts of *this* problem (e.g. dispatch for Uber, OT for Docs, the frontier for a crawler).
7. **Bottlenecks and failure modes.** What breaks first at 10×, what happens when each component dies.

## Practice: problems not built yet

Good next exercises. Design them on paper first, then reuse the patterns above.

| Problem | Asked because it tests | Reuse from |
|---|---|---|
| **Distributed message queue** (Kafka) | Partitions, offsets, consumer groups, delivery guarantees | [messaging](messaging), [notification-system](notification-system) (Redis Streams consumer groups, XAUTOCLAIM) |
| **Payment system / wallet** | Idempotency, double-entry ledger, reconciliation | [splitwise](splitwise), [Part 2 amazon](../system-design-eg-2/amazon), [Part 2 poker](../system-design-eg-2/poker), [Part 2 ticketmaster](../system-design-eg-2/ticketmaster) (idempotent charges, refunds) |
| **Hotel booking (Airbnb / Booking.com)** | Date-range availability, holds with expiry, overbooking policy | [Part 2 ticketmaster](../system-design-eg-2/ticketmaster), [flight-booking](flight-booking) |
| **Yelp / nearby places** | Geohash, quadtree, S2 / H3 | [google-maps](google-maps), [doordash](doordash) |
| **Leaderboard, top-K / trending, ad click aggregation** | Sorted sets, Count-Min Sketch, windowed stream processing | [Part 2 poker](../system-design-eg-2/poker), [Part 2 youtube](../system-design-eg-2/youtube) |
| **Metrics monitoring / log aggregation** | Time-series storage, downsampling, push vs pull, alerting | [doordash](doordash) (ClickHouse analytics) |
| **Distributed job scheduler / code judge** | Leases, delayed queues, retries, sandboxing | [web-crawler](web-crawler) |
| **Spotify** | Audio over CDN, playlists, collaborative filtering | [Part 2 netflix](../system-design-eg-2/netflix), [Part 2 instagram](../system-design-eg-2/instagram) |
| **Stock exchange / matching engine** | Order book, deterministic single-threaded engine, event log | [Part 2 poker](../system-design-eg-2/poker) |

[top.md](top.md) lists all of these and the concepts each one tests.
