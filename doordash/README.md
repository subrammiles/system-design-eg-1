# Food Delivery (DoorDash / Uber Eats-style)

A runnable implementation of the `set2/1-location/3-doordash` design. Food delivery is a
three-sided marketplace: consumers order, restaurants cook, and couriers deliver.

| The design's problem | Built here as |
|---|---|
| **1. User ↔ restaurant matching** (discovery) | **Elasticsearch** search with a geo filter, fuzzy matching ("buger"), trigram matching ("pizza" ~ "pizzeria") and dish-level matches. Veg, cuisine and sort filters (relevance, nearest, rating, fastest). Results carry ETA buckets. A Redis result cache is invalidated through a catalog version number. |
| **2. Restaurant ↔ courier matching** (2-stage, just-in-time) | Orders wait in a **dispatch queue until `ready_at − lead`**. They are **batched** (same restaurant, ready within 5 min, drops within 2 km). Candidates come from **H3 rings** 1 → 2 → 4 and are scored by the notes' formula. 3 offers go out at once and **the first accept wins**. |
| **3. Read-heavy menus** (CQRS) | PostgreSQL is the write side. An outbox feeds Kafka (CDC), and an indexer updates Elasticsearch (**externally versioned**) and the Redis menu (**write-through**). The edge caches menus like a **CDN**. **Request collapsing** happens at the edge (nginx cache lock) and at the origin (in-process promise plus Redis lock). |
| **4. Write-heavy locations** | WebSocket gateway (= the "Location Ingestor") → **Kafka** → location sink: glitch filter → **snap-to-road** → **Redis** (real time) and **ClickHouse** (batched analytics, 90-day TTL). |
| **5. Distributed transactions** | **Order saga**: charge → PAID → restaurant → courier → delivered. Cancel or reject runs compensations: refund (with a grace-period policy), stop the kitchen, release stock and coupon, roll back reward points, pull the order out of dispatch. A refund that keeps failing raises a **support ticket**. |

Also included:
- Ordering: idempotent order creation, atomic **inventory** decrements, and **coupons** (percent, flat or free delivery; per-user and global limits; new-users-only; minimum order).
- Pricing: price = items + distance-based delivery fee + **surge** + small-order fee + tax. Premium users get free delivery above ₹199.
- Order handling: restaurant **accept timeout**, live **tracking with road ETA**, pickup and drop **geofences**, double-checked courier assignment.
- **Radius contraction** when couriers are scarce.
- Notifications over WebSocket, or **mobile push** when the app is offline.
- **Distributed tracing**, a WAF and rate limiting.

The road network is the synthetic Bengaluru city from the `google-maps` project. It has 240 seeded
restaurants across 7 cuisines. A simulator runs 30 couriers, 240 restaurant tablets and background
customers.

## Architecture

```
 Consumer ─┐                    ┌ /api ─► API ×2 ──── tx + outbox ─────────► PostgreSQL (write side)
 Tablet  ──┼─► nginx edge ──────┤        │ discovery ─► Elasticsearch          restaurants · menu_items(stock) · orders
 Courier ──┘   WAF · 429 · LB   │        │ menu ─► Redis (collapsing)          coupons · deliveries · dispatch_queue
               CDN menu cache   └ /ws ─► WS gateway ×2 (Location Ingestor)    payments · rewards · outbox ─┐
                                              │ pings, offer replies                                      │ jobs: relay
                                              ▼                                                           ▼ (LISTEN/NOTIFY)
   Kafka:  courier-locations[courier]   dispatch-events[H3 zone]   order-events[order]   catalog-changes[restaurant]
                 │                              │                        │                       │
        location sink                    dispatch ×2               order saga + payments     indexer (CDC)
        glitch → snap-to-road            planner: JIT + batching   charge/refund/reconcile    ES doc (external version)
        Redis courier:{id}, H3 cells     matcher: H3 rings, score  compensations              Redis menu (write-through)
        track:{order} + ETA ──► rider    first accept wins (PG)    notifications ──► WS / push catalog:version++
        ClickHouse (batched)             scarce:{market} ──► discovery shrinks to 3 km
```

`npm run diagram` regenerates [`docs/architecture.drawio`](docs/architecture.drawio).

### Where each part of the notes lives

| Notes | Code |
|---|---|
| API Gateway (auth, rate limiting, routing) | `gateway/nginx.conf` (WAF, `limit_req`, LB, CDN), plus HMAC tokens checked in the API |
| Restaurant Discovery Service | `GET /restaurants` in `src/api/server.js`, with `src/shared/catalog.js` (index definition and query) |
| Order Service (critical path), MySQL `orders` with `version` | `src/api/server.js`, `src/shared/orders.js` (conditional transitions, optimistic `version`), `scripts/schema.sql` |
| Delivery Matching (Dispatcher), scoring function, batching, H3 | `src/dispatch/worker.js`, `courierScore` / `canBatch` in `src/shared/rules.js` |
| Location Service (333k writes/s → Kafka → Redis + Cassandra/ClickHouse) | `src/ws-gateway/server.js` (ingestor) and `src/workers/location-sink.js` |
| Payment Service, SAGA, Reward Service rollback | `src/workers/orders.js` |
| Notification Service (push + WebSockets) | `src/workers/notifications.js`, `src/shared/push.js` |
| Pricing (`item_cost + delivery_fee + surge + taxes`) | `priceOrder` in `src/shared/rules.js`; surge in `src/workers/jobs.js` |
| Edge cases: restaurant rejects / courier cancels / payment fails / no couriers | Reject saga plus accept timeout; `POST /deliveries/:id/cancel` → rematch; `PAYMENT_FAILED` plus reconciliation; ring expansion → scarcity → radius contraction |
| Thundering herd, GPS drift | Request collapsing at the edge and origin; snap-to-road in the location sink |
| Coupons, inventory, veg filters, sorting, ETA buckets (from `draftfood`) | `evaluateCoupon`, conditional stock decrement, ES filters, `etaBucket` |

## Key design decisions

**Just-in-time, two-stage matching.**
- Accepting an order does *not* call a courier, who would wait 20 minutes at the counter.
- Instead it writes `dispatch_queue(due_at = ready_at − lead)`.
- A single planner releases due orders. Leadership is held through a PG advisory lock, so any
  dispatcher can take over.
- When an order falls due, the planner **pulls forward** compatible orders that aren't due yet: same
  restaurant, ready within 5 minutes, drops within 2 km. Up to 2 orders go to one courier.
- In the demo, Chen's order (ready 24 s later) rode along with Ben's.

**H3 rather than radius queries.**
- The location sink keeps each available courier in a set per res-8 cell (about 0.5 km edge).
- The matcher unions `gridDisk(restaurantCell, k)` for k = 1, 2, 4 until it has 3 candidates, with a
  hard 3 km pickup cap.
- Kafka partitions dispatch by the restaurant's res-6 zone, so one dispatcher owns a zone and sees
  an offer's replies in order.
- Surge and scarcity are kept per res-7 market.

**The score is the notes' formula, made concrete.**
- Proximity: road ETA from A\*.
- **Arrive-when-ready fit**: `|eta − timeUntilFoodReady|`. Both early (an idle courier) and late
  (cold food) cost points.
- Vehicle fit: bikes for single short drops, cars for batches and long drops.
- Rating.
- Fairness: fewer deliveries in the last hour ranks higher.

**CQRS with versioned projections.**
- The indexer never trusts event payloads. It re-reads the restaurant from PostgreSQL and writes the
  Elasticsearch document with `version_type=external_gte` set to `restaurants.version`.
- Elasticsearch itself therefore rejects replayed or reordered CDC events.
- The Redis menu is rebuilt, not deleted, on each change, and only moves forward (Lua compare).
  Editing a popular menu never makes it go cold.

**Request collapsing, twice.**
- At the edge: `proxy_cache_lock` sends one origin fetch per menu.
- At the origin (cache evicted, 150 concurrent requests across 2 API instances): concurrent misses
  in one process share a promise, and across processes a Redis `SET NX` lock lets one load while
  the others poll the cache.
- Demo result: **150 requests → 1 PostgreSQL read**.

**The saga does not pretend payment is synchronous.**
- A charge timeout is **UNKNOWN**. The reconciler looks it up at the gateway by idempotency key; it
  never charges blindly again.
- If the consumer cancels while the charge is in flight, the cancel saga finds nothing to refund
  yet. When the late charge then succeeds, the charge step refunds it.
- Cancel refund policy:
  - before the restaurant accepts, or within the grace period: full refund;
  - afterwards: delivery fees only, and the kitchen gets a "STOP" push.
- Stock is restocked only if the food wasn't cooked.

**Correctness lives in the database.**
- Stock uses `UPDATE … SET stock = stock − q WHERE stock >= q` (3 buyers, 2 Tiramisu: exactly 2 win).
- Coupons take a row lock, with a `CHECK (used_count <= total_limit)` backstop (6 racers, limit 3:
  exactly 3 win).
- Courier assignment uses conditional updates plus a partial unique index (one active trip per
  courier).
- Order transitions are `WHERE status = ANY(from)` with a `version` bump.

## Run it

```bash
docker compose up -d --build        # ~1 min (Elasticsearch + ClickHouse start slowly)
npm install && npm test             # rules: state machine, pricing, coupons, refunds, surge, scoring, batching
npm run demo                        # end-to-end: 50 checks, ~3.5 min
npm run diagram
docker compose down -v
```

Host ports: `8081` edge (`GATEWAY_HOST_PORT`), `5440` PostgreSQL, `6391` Redis. The demo uses the
last two only to verify state and to evict one cache entry.

Demo timings are set in `docker-compose.yml`; production values are in `src/shared/config.js`:

| Setting | Demo | Production |
|---|---|---|
| Courier lead time | 20 s | 5 min |
| Offer timeout | 5 s | 15 s |
| Restaurant accept timeout | 20 s | 2 min |
| Cancel grace period | 10 s | 60 s |
| Menu CDN TTL | 10 s | 60 s |
| Glitch-filter limit | 600 km/h | 150 km/h |

The glitch-filter limit is raised because the simulators run on compressed time.

### Demo output (abridged, one run)

```
▶ Restaurants onboard (write side: PostgreSQL) -> CDC -> Kafka -> Elasticsearch + Redis (read side)
  ✔ 3 restaurants + 8 items written to PostgreSQL; searchable in Elasticsearch 1538 ms later
▶ Discovery
  ✔ typo "buger" -> Smash Burger Co 92B7 first (fuzzy match, 9 ms)
  ✔ "pizza" finds "Napoli Pizzeria 92B7" although no dish says "pizza" (trigram: pizza ~ pizzeria)
  ✔ sort=fastest (prep + ride): Smash Burger Co 0-20 min, Napoli Pizzeria 20-30 min, Wok Express (Malleshwaram) 20-30 min
▶ Menu reads
  ✔ 150 concurrent requests on a cold menu across 2 API instances -> 150 served from 1 PostgreSQL read
  ✔ unchanged menu revalidates with 304 Not Modified (no body)
▶ GPS drift
  ✔ raw fix 25.0 m off "Outer Ring Road South" -> stored on the road (dispatch + geofences use the snapped point)
▶ Order
  ✔ food ready in 36 s; no courier sent yet - queued until ready_at - 20 s (09:23:15)
  ✔ dispatch started 17 s after acceptance (just in time, not at accept)
  ✔ 3 couriers offered at once (H3 ring search, scored); all accepted, Rider M 92B7 won, 2 told "taken"
  ✔ pickup from 750 m away refused (must be at the restaurant)
  ✔ consumer saw 11 live positions; latest ETA 154 s
  ✔ consumer got every status live: PAID → ACCEPTED → PREPARING → COURIER_ASSIGNED → READY → PICKED_UP → DELIVERED
▶ Distributed trace of the order
    +     0 ms  api(api-2)             order.created
    +    13 ms  order-saga             payment.succeeded
    + 16422 ms  dispatch(17a74fc8f6e8-1) dispatch.planned
    + 16434 ms  dispatch(17a74fc8f6e8-1) dispatch.offered
    + 16587 ms  ws-gateway(ws-2)       offer.accepted
    + 16595 ms  dispatch(17a74fc8f6e8-1) dispatch.matched
▶ Batching
  ✔ planner pulled Chen's order (ready 24 s later) forward into Ben's delivery: one offer for 2 orders, Rider L 92B7 took both
▶ Inventory / coupons
  ✔ 2 orders accepted, 1 refused ITEM_UNAVAILABLE "Tiramisu is sold out" (conditional decrement: stock never goes below 0)
  ✔ exactly 3 redemptions (3 refused: "coupon fully redeemed")
▶ Cancel after the restaurant started cooking (grace period over)
  ✔ refunded ₹20.00 of ₹647.90 (delivery fees only); kitchen told: "The customer cancelled - stop preparing this order"
  ✔ reward points rolled back: +64 earned, -64 rolled back
▶ Payments
  ✔ gateway timed out (outcome unknown) -> reconciled by idempotency key -> PAID, charged exactly once
  ✔ refund failed 3x -> compensating action: support ticket #7, consumer told "Your refund is delayed - our support team has been notified"
▶ No couriers near a market -> flagged scarce -> discovery contracts its radius
  ✔ normal: radius 5 km shows Corner Cafe (0.8 km), Faraway Thali (4.0 km)
  ✔ no courier within reach -> market flagged scarce; search now 3 km: only Corner Cafe 92B7
All 50 checks passed.
```

The demo opens its own restaurants and couriers in empty corners of the city, while the simulated
marketplace keeps running in the centre. It is re-runnable: it passed **4 consecutive runs** on one stack,
then 2 more on a freshly built one. During those runs the background simulation delivered 101 orders, 9 of them as 2-order
batches, and ClickHouse stored about 20k pings with an average drift of 2.4 m.

## Bugs found while building it

1. **A discovery cache could hold stale results for its whole TTL.** The cache key includes
   `catalog:version`, which the indexer bumped right after writing to Elasticsearch. Elasticsearch is
   *near* real time: a new document appears only at the next 1 s refresh, so a search in that
   window cached the old result under the new version. Fixed by bumping again after the refresh
   interval. This only surfaced once a run happened to search inside that window.
2. **Scarcity flags covered almost the whole city.** Flagging H3 ring 2 at resolution 7 means about
   5 km around a restaurant. One stuck order then shrank discovery for most users. It now flags the
   market and its direct neighbours (about 3 km).
3. **Simulated couriers could be matched to a far corner.** Ring 4 at resolution 8 reaches about
   3.7 km. Added a hard 3 km pickup cap, which a real dispatcher needs anyway.
4. **The edge rate limit counted a deliberate request herd as abuse.** 300 parallel menu requests
   exceeded the burst allowance of 200. The test now uses 150, within the limit.
5. **The drift test raced its own pings.** It teleported the courier, which the glitch filter
   correctly dropped. It also identified "my fix was processed" by latitude only, which never
   changes on a north–south road. It now drives there and compares the full position.
6. **Two correct "sold out" answers.** A buyer arriving after stock hit 0 is refused at pricing time
   (`ITEM_UNAVAILABLE`). One racing the last unit is refused by the conditional decrement
   (`OUT_OF_STOCK`). Both are right, and both are accepted.

## Not implemented / simplifications

- **One city** (`blr`). Every key, topic and index is per city, so more cities are more shards.
- **One PostgreSQL** instead of separate Order, Restaurant and Payment databases. The module
  boundaries and the outbox are kept.
- **CDC uses an outbox table**, not Debezium reading the WAL. The pattern and delivery guarantees
  are the same, without the extra moving part.
- **Elasticsearch gets full re-projections.** There are no partial `_update`s, which would conflict
  with external versioning. There is no semantic (vector) search, and items are an `object` field,
  not `nested`.
- Snap-to-road projects each fix onto the best road segment. It is not an HMM map-matcher over the
  whole trace, so trip polylines aren't reconstructed.
- Batching is limited to the same restaurant (the notes' "same mall" generalisation is left out),
  with up to 2 orders. Stop order is nearest-first.
- Payments use a mock gateway; restaurant payouts and courier earnings ledgers are left out.
- Demand for surge comes from SQL over recent orders. A real system would use a stream aggregation
  such as Flink.
