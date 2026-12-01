# Ride Hailing (Uber-style)

A runnable implementation of the Uber design from `set2/uber`. The folder used to hold only two
draw.io diagrams. Those diagrams now live in [`docs/`](docs/), next to a regenerated
[`docs/architecture.drawio`](docs/architecture.drawio) that matches what this code actually runs
(`npm run diagram`).

| Feature | Technique |
|---|---|
| Driver locations | WebSocket pings, then **Redis GEO** as the hot path. Kafka feeds Cassandra as the cold path (90-day history). |
| Matching (DISCO) | Kafka `dispatch-events` is keyed by **pickup cell**, and a consumer group gives each cell exactly one owner. Search expands 1 → 3 → 5 km. Candidates are ranked by **road-network A\* ETA**, rating, acceptance rate and idle time. Offers go out in **batches of 3**. |
| Double booking | **First accept wins** inside one PostgreSQL transaction, using conditional updates. Partial unique indexes allow one active ride per driver and one open ride per rider. |
| Pricing | The **signed upfront quote** is honoured. The fare is **recalculated** only if the GPS-traced route is more than 25% longer than estimated. |
| Surge | Demand/supply per geohash-6 cell over a 5-minute window, **Gaussian-smoothed** over the 8 neighbours and capped at ×3. |
| Live tracking / nearby cars | Redis pub/sub (`track:{ride}`). Nearby cars are fanned out per geohash cell; a rider subscribes only to the 9 cells around them. |
| Payments | A **saga** over Kafka `trip-events`, with an idempotency key per attempt. A decline adds to the rider's **outstanding balance**, which blocks new requests. A timeout is resolved by **reconciliation**. |
| Reliability | Transactional outbox. A sweeper re-dispatches orphaned rides. Dispatchers fail over through Kafka rebalance. An **encrypted trip digest on the driver's phone** supports data-centre failover. |
| Also | Double-blind ratings, scheduled rides, streaming fraud flags, a WAF with rate limiting, and a distributed trace per ride. |

The road network is the synthetic Bengaluru-centred city from the `google-maps` project: a 41×41
grid of about 10 km × 10 km, with 1,677 intersections and 5,266 segments.

## Architecture

```
 Rider app ─┐                ┌─ /ws ──► WebSocket handler ×2 ──── GEOADD / publish ─────► Redis (hot)
            ├─► nginx edge ──┤          (least-conn LB)      └─ batched pings ──► Kafka   geo:{region} driver:{id}
 Driver app ┘   WAF 403      └─ /api ─► API ── tx + outbox ─► PostgreSQL                  gw:{gw} track:{ride} cell:{gh6}
                rate limit 429           │                    (live trip DB)               surge:{region} trace:{id}
                X-Request-Id             └─ surge / nearby / idempotency ─► Redis
                                                     │
                       jobs: outbox relay ───────────┴──► Kafka: driver-locations · dispatch-events[cell] · trip-events[ride]
                                                                │                 │                    │
                                     dispatch ×2 (consumer group = cell owner) ◄──┘                    │
                                       GEOSEARCH → filter → A* ETA → score → offers via gw:{gw}        │
                                       first accept wins (PG conditional UPDATE)                       │
                                     payments ◄─ saga ─ trip-events ───────────────────────────────────┤
                                       → payment gateway (idempotency key) → receipt / outstanding balance
                                     analytics ◄─ all streams → surge map, scarcity, fraud flags ─────┘
                                     jobs ─► Cassandra: location_history, trip_points, trips_by_rider/driver
```

### Mapping from the original diagrams

| Original box | Here |
|---|---|
| Web Application Firewall, then Load Balancer | `gateway/nginx.conf`: blocks scanner user agents and SQLi/XSS patterns, rate-limits, uses least-conn for sockets and stamps every request with a trace id. |
| CDN | Not needed: there are no static assets or tiles here (see the `google-maps` project). |
| WebSocket handlers 1..n | `src/ws-gateway/server.js`, run twice. A user→handler map (`ws:user:{id}`) lets any service push to any user. |
| Location Service | Part of the WebSocket handler: glitch filter, then Redis GEO, then batched Kafka. |
| Cab Finder Service | `src/dispatch/worker.js` (DISCO). |
| Cab Request / Trip / Driver / User services | `src/api/server.js` plus `src/shared/rides.js`. They are one deployable, with clear modules. |
| Redis Cluster | Redis: GEO index, driver state, pub/sub, surge map, idempotency, traces. |
| Driver MySQL / User MySQL / Trip DB / Payments DB | One PostgreSQL. Every table has an owner module; trips need cross-table transactions. |
| Cassandra | Cold path: GPS history (TTL 90 days), trip points, archived trips by rider and by driver. |
| Kafka | Three topics with deliberate keys: driver, pickup cell, ride. |
| Payment Service / Payments DB | `src/payments/worker.js`: saga, idempotency, reconciliation. |
| Spark | `src/analytics/worker.js`: streaming surge, scarcity and fraud. |
| *(new)* | `src/jobs/worker.js`: outbox relay, archiver, scheduler, stale drivers. `sim/drivers.js`: a 40-car fleet. |

## Key design decisions

**Shard dispatch by geography, not by ride.**
- The `dispatch-events` key is the pickup's geohash-5 cell, about 5 km across.
- A driver's `offer_response` is published with the **same key**, so the reply lands on the
  partition, and therefore the dispatcher, that sent the offer.
- One process sees a ride's whole conversation in order, with no cross-node locks. This is what
  Uber's ringpop achieved with consistent hashing.
- When a dispatcher dies, Kafka hands its partitions to a survivor. The demo kills one: the ride
  is matched about 15 s later if the dead process owned its cell (the session timeout), or at once
  if it did not.

**Rank on road ETA, not crow-flies distance.**
- GEOSEARCH finds candidates cheaply.
- A\* over the road graph runs only for the 10 straight-line nearest, which is the expensive part.
- Score = 0.6 ETA + 0.15 rating + 0.15 acceptance rate + 0.1 idle time. Idle time keeps the
  nearest driver from taking every ride.

**First accept wins, enforced by the database.**
- Three offers go out together. Acceptance runs in one transaction:
  - `ride_offers … FOR UPDATE`;
  - `drivers` AVAILABLE→ON_TRIP;
  - `rides` DISPATCHING→ACCEPTED.
- Every update is conditional. A loser's transaction finds the offer already `WITHDRAWN` and gets
  "offer closed". In the demo, all three drivers accept within 1 ms: exactly one wins and two are
  told "taken".

**Every state change goes through an outbox.**
- A ride row and its Kafka event commit together. A single relay holds a PG advisory lock, so
  events keep commit order.
- Consumers are idempotent: payments by idempotency key, transitions by conditional updates.
- A sweeper reclaims rides stuck in DISPATCHING for more than 25 s, for example after a dispatcher
  crashed mid-match.

**Upfront price, not a meter.**
- `/estimate` returns an HMAC-signed quote covering fare, surge, distance and expiry. `POST /rides`
  honours it if it is valid and for the same trip, and re-prices otherwise.
- At completion the GPS-traced distance, summed by the WebSocket handler during IN_PROGRESS, is
  compared with the estimate. The rider pays the quote unless the route was more than 25% longer.
- The demo's 5.6 km detour on a 1.5 km trip is recalculated.

**Surge is smoothed.**
- Raw multiplier = `1 + (demand/supply − 1) × 0.5`, capped at ×3.
- Each cell's published value is 0.5 × itself + 0.0625 × each of its 8 neighbours. There is no
  price cliff at a cell edge, so drivers don't crowd onto the expensive side of a street.
- Demo: 8 requests and no drivers give a raw ×3, which publishes as ×2 in the cell and ×1.13 next door.

**The payment saga does not roll back the trip.**
- The trip happened. A declined card becomes a recorded debt: the ride's `payment_status = FAILED`
  and the rider's `outstanding_balance` grows.
- `POST /rides` answers 402 until `/me/settle` retries with a new card, using a new idempotency key
  per attempt.
- A timeout is **UNKNOWN**, never "failed". The reconciler looks the charge up by its key, so the
  rider is never charged twice. Demo: `tok_slow` times out after 3 s and is reconciled to one
  SUCCEEDED payment.

**Data-centre failover from the driver's phone.**
- After every transition the driver receives an AES-256-GCM sealed digest of the trip.
- If the region's trip DB lost the trip, the driver's app posts the digest to `/recover/trip`, which
  rebuilds the row.
- Tampered digests, and digests replayed by another driver, are rejected.

**Hot / warm / cold location data.**

| Path | Store | Latency |
|---|---|---|
| Hot | Redis GEO + hash | under 1 ms; matching reads only this |
| Warm | Kafka `driver-locations`, batched every 250 ms, best effort | streamed |
| Cold | Cassandra `location_history` (day-partitioned, TTL 90 days) and `trip_points` | written in batches |

Completed and paid trips are archived to Cassandra `trips_by_rider` / `trips_by_driver`, which
keeps the live PostgreSQL small.

**One trace per ride.**
- nginx sets `X-Request-Id`. The API stores it on the ride, and it travels in Kafka headers and
  offer messages.
- Every service appends spans to `trace:{id}`. `GET /api/traces/:id` shows api → dispatch →
  ws-gateway → payments on one timeline.

## Run it

```bash
docker compose up -d --build        # ~1 min the first time (Cassandra is slow to start)
npm install && npm test             # rules: fares, surge, smoothing, ranking, quotes, digests
npm run demo                        # end-to-end: 44 checks, ~2.5 min
npm run diagram                     # regenerate docs/architecture.drawio
docker compose down -v
```

| Host port (env var) | Service |
|---|---|
| 8080 (`GATEWAY_HOST_PORT`) | nginx edge: `/api/*`, `/ws` |
| 5439 (`PG_HOST_PORT`) | PostgreSQL (the demo verifies through it) |
| 6390 (`REDIS_HOST_PORT`) | Redis |

Demo-friendly timings are set in `docker-compose.yml`:

| Setting | Demo | Production |
|---|---|---|
| Offer timeout | 4 s | 10 s |
| Scheduled-ride lead | 20 s | 10 min |
| Glitch-filter limit | 1000 km/h | 200 km/h |

The glitch-filter limit is raised because the simulators run on compressed time.

### Demo output (abridged, one run)

```
▶ Request -> DISCO dispatch: expanding search, road ETA, ranking, batched offers
  ✔ upfront price honoured from the signed quote: ₹242.00
  ✔ one batch of 3 offers (top-ranked of 4): A, B, C
  ✔ all three accepted; Demo XL A won, the other two were told "taken" - exactly one assignment
▶ Trip with a long detour -> fare recalculated from the GPS-traced distance
  ✔ traced 5.59 km vs 1.50 km estimated -> ₹242.00 became ₹405.00 (recalculated (route 25%+ longer than estimated))
▶ Distributed trace of the ride (X-Request-Id carried through HTTP, Kafka headers, sockets)
    +    0 ms  api                      request.received
    +  101 ms  dispatch(6784c5a4b781)   dispatch.received
    +  109 ms  dispatch(6784c5a4b781)   dispatch.offered
    +  260 ms  ws-gateway(ws-1)         offer.accepted_by_driver
    +  267 ms  dispatch(6784c5a4b781)   dispatch.matched
    + 2093 ms  api                      ride.arrived
    + 2102 ms  api                      ride.in_progress
    +30960 ms  api                      ride.completed
    +31061 ms  payments                 payment.succeeded
▶ Declined card -> saga compensation: outstanding balance blocks new requests until settled
  ✔ new request refused: 402 "settle the unpaid ₹242 before requesting a new ride"
▶ Data-centre failover: trip rebuilt from the encrypted digest on the driver's phone
  ✔ tampered digest rejected (AES-GCM authentication)
  ✔ trip restored as IN_PROGRESS from a 0s-old digest
▶ Surge: demand flood in an empty corner of the city
  ✔ 8 requests, 0 drivers in cell tdr4n3: surge x1 -> x2
  ✔ Gaussian smoothing: neighbouring cell tdr4n0 x1.13 (no price cliff at the cell edge)
▶ Dispatcher failover: kill one dispatcher; Kafka hands its cells to the survivor
  ✔ dispatcher killed mid-traffic; ride still matched 0.2 s later (rebalance / sweeper)
All 44 checks passed.
```

The demo is re-runnable and passed three consecutive runs against one stack:
- it uses a random pickup each run;
- its own XL cars go offline at the end;
- it picks a surge corner whose cell no earlier run flooded within the 5-minute window.

The simulated fleet (MINI/SEDAN) runs throughout, so offers to the demo's XL cars stay
deterministic.

## Bugs found while building it

1. **nginx returned 502 after a redeploy.** Upstream names were resolved once at startup, and a
   rebuilt container got a new IP. Fixed with `resolver 127.0.0.11` and `server … resolve` in a
   shared-memory `zone`.
2. **The glitch filter dropped honest pings.** Speed is measured between two consecutive fixes on
   the server clock. An extra keep-alive ping between two moving pings halves the gap, so a
   legitimate 120 m step looked faster than 1000 km/h. The demo now pauses keep-alives while
   driving. In production, use device timestamps or a minimum gap.
3. **Rider cancel failed with 500** (PG `42P08`). `$2` was used both as a value and inside
   `CASE WHEN $2 > 0`, so Postgres could not infer one type. Fixed with an explicit `::bigint`.
4. **Traces were fragmented.** Events after creation (arrived, completed, payment) were filed under
   each HTTP call's own request id. The ride's trace id now takes precedence.
5. **ioredis on a subscriber connection** logged "Connection in subscriber mode" because its INFO
   ready check runs after SUBSCRIBE. Subscriber connections now skip the ready check.
6. **The fleet looked like GPS glitches.** The ×6 time-compressed simulator moves at about
   240 km/h. The compose file raises the limit, with a comment.
7. **A demo re-run collided with the previous run's surge**, because the 5-minute demand window was
   still open. The demo now picks a cell that is currently surge-free.

## Not implemented / simplifications

- **One region** (`blr`). Every key and topic is regional, so more regions are copies. Cross-region
  failover is shown only through the digest.
- **One PostgreSQL** stands in for the per-service MySQL databases, and API services are one
  process. The module boundaries are kept.
- **Kafka consumer groups stand in for ringpop.** Rebalancing is coarser: a 15 s session timeout,
  then every partition reshuffles.
- Payments are a mock gateway. Pickup ETA uses free-flow speeds, without the live traffic layer
  from `google-maps`.
- The analytics state is in memory (a restart forgets 5 minutes of demand). A real system would use
  Spark/Flink with checkpointing.
- Surge cells, radii, fees and weights are constants in `src/shared/config.js`, not learned.
