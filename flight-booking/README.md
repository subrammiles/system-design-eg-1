# Flight Booking System

Runnable implementation of the flight booking design. The golden rules from the design:

1. **Inventory is sacred:** a seat is never sold twice.
2. **Booking is a distributed transaction:** reserve, then pay, then confirm, as a saga with compensations.
3. **Separate read and write paths:** search is cached and eventually consistent; booking is strict.
4. **Always reserve temporarily first:** holds expire.
5. **Survive peak traffic:** a waiting room for flash sales, plus rate limits.

**Stack:** Node.js services (search, booking, worker), PostgreSQL (the strongly consistent booking
database), Redis (seat locks, seat-map bitmaps, virtual inventory, search cache, waiting room,
event stream), and mock external systems (a payment gateway and a partner GDS).

## Architecture

```
            READ PATH (95%) — eventually consistent                    WRITE PATH (5%) — strongly consistent
 GET /flights/search ─► search service                       POST /bookings/hold ─► booking service
   schedules: Redis cache (5 min) ◄─ read-only DB role         1. Redis: lock ALL seats (Lua, SET NX PX)
   seats left: Redis virtual inventory avail:{flight}:{cabin}  2. DB: UPDATE seats … WHERE status='AVAILABLE' AND version=n
   price: dynamic (load factor × days to departure)               UPDATE cabin_inventory … WHERE held+sold+n <= sell_limit
   partner fares: GDS ─ circuit breaker + 800 ms timeout          INSERT booking HELD (expires 10 min, price locked)
                                                             POST /bookings/:id/pay  (saga)
 GET /flights/:id/quote  ─ live price refresh + signed quote    PAYMENT_PENDING → gateway charge (idempotency key)
 GET /flights/:id/seats  ─ Redis bitmap, 1 bit per seat           ├ success → confirm: seats BOOKED, PNR ─ fails? → REFUND + release
                                                                  ├ declined → back to HELD (retry with another card)
                                                                  └ unknown  → reconciler asks the gateway later
 worker: expire holds · reconcile payments · retry refunds · outbox → stream → email/SMS
         · waiting-room drain (leaky bucket) · virtual-inventory resync
```

| Design topic | Code |
|---|---|
| Seat locking (Redis lock + optimistic DB version) | `hold()` in [src/booking/bookingService.js](src/booking/bookingService.js), [src/shared/inventoryCache.js](src/shared/inventoryCache.js) |
| Saga: reserve → pay → confirm, compensations | `pay()`, `onChargeResult()`, `confirm()`, `compensateAfterPayment()` in [bookingService.js](src/booking/bookingService.js) |
| Payment gateway client (SUCCEEDED / FAILED / UNKNOWN) | [src/booking/gateway.js](src/booking/gateway.js) |
| Hold expiry, payment reconciliation, outbox, notifications, waiting room | [src/worker/worker.js](src/worker/worker.js) |
| Search: cache, virtual inventory, dynamic price, GDS circuit breaker | [src/search/server.js](src/search/server.js), [src/domain/circuitBreaker.js](src/domain/circuitBreaker.js) |
| Pricing, seat layout, overbooking, refunds, PNR, signed quotes | [src/domain/rules.js](src/domain/rules.js) |
| Schema (state machine, versions, CHECK constraints) | [scripts/schema.sql](scripts/schema.sql) |
| Mock gateway / GDS | [mocks/](mocks/) |

## Key design decisions

### 1. No double booking: Redis lock first, the database decides
The design's "industry pattern": acquire a Redis lock, validate the seat, update the DB with optimistic locking, commit, then release the lock.

- **Redis seat locks** (`SET lock:seat:{flight}:{seat} <booking> NX PX`) are taken for **all** requested seats in one Lua script.
  - Two people grabbing overlapping seats (`[22A,22B]` vs `[22B,22C]`) can't half-succeed or deadlock.
  - Losers get 409 without touching the database.
- **The database is the final arbiter.** It uses `UPDATE seats SET status='HELD', version=version+1 WHERE status='AVAILABLE' AND version=<read>`, so if Redis lost a lock (failover), the update matches 0 rows and the second buyer still gets 409. The demo deletes a lock from Redis to prove this.
- **The DB also enforces counters itself:** `CHECK (held + sold <= sell_limit)` on `cabin_inventory`, and `CHECK ((status='AVAILABLE') = (booking_id IS NULL))` on `seats`.
- **The seat state machine:** AVAILABLE → HELD → BOOKED, and back to AVAILABLE on expiry, failure or cancel.

### 2. The booking saga: reserve, pay, confirm
A booking spans inventory, payment and ticketing, so there's no single ACID transaction. Each step is persisted and has a compensation:

| Step | Success | Failure → compensation |
|---|---|---|
| Hold | seats HELD 10 min, price locked | 409, nothing to undo |
| Mark `PAYMENT_PENDING`, record the payment attempt | — | — |
| Charge (gateway, idempotency key `charge:<booking>:<attempt>`) | captured | **declined:** back to HELD, retry another card · **unknown** (timeout/5xx): never guess, the reconciler asks the gateway |
| Confirm: seats BOOKED, counters held→sold, PNR | CONFIRMED + notification | **money taken but confirm impossible** (e.g. the airline cancelled the flight meanwhile): **refund** + release seats → `REFUNDED_FAILED` |

No database transaction is held open while waiting on the gateway.

### 3. Idempotency everywhere
- **The client's `Idempotency-Key`** on hold and pay is claimed in the DB *before* any work. A retry replays the stored response (`Idempotent-Replay: true`); a duplicate still in flight gets 409; reusing a key with a different body gets 422.
- **Gateway calls carry our own idempotency key per payment attempt**, so a double click, a retry or the reconciler can never charge twice. Refunds work the same way.
- **The demo checks it:** a concurrent double-click produced `[200, 409]` and exactly **one** gateway charge.

### 4. Holds expire
Holds are released by a **DB-polling worker**, not Redis key-expiry notifications. Those are fire-and-forget: a release would be lost if no subscriber happened to be connected. A hold in `PAYMENT_PENDING` is never expired blindly: its payment is reconciled first.

### 5. Search vs booking: eventual vs strong consistency
- **Search runs as a separate service with a read-only DB role** (a replica in production).
- **Schedules** are cached in Redis for 5 minutes.
- **Availability** comes from **virtual inventory counters** in Redis. The booking path updates them after every commit, and the worker resyncs them from the DB to fix drift.
- **Price** is computed per request from those counters: dynamic pricing by load factor and days to departure.
- It's fine for search to show a just-sold-out flight for a moment. The booking path re-checks everything.
- **Price refresh before payment:** `GET /quote` computes the live price from physical inventory and returns an **HMAC-signed quote**. Holding with it locks that price for 10 minutes, so there's no "₹5,000 in search, ₹8,000 at checkout". A tampered quote is rejected.
- **Seat map:** a Redis **bitmap**, 1 bit per seat (a 176-seat A320 is 23 bytes), giving O(1) checks. It's updated just after each commit, so it can lag the DB by milliseconds. That's harmless: a stale "free" seat simply fails the hold with 409.

### 6. Flash sales: waiting room (fair queue + leaky bucket)
- Flights flagged `high_demand` require a **queue ticket**. Users join (`INCR tail`, ticket bound to the user) and the worker admits N per second (`head += rate`, FIFO).
- In the demo, 200 users competed for 20 seats: exactly **20 holds, for tickets 1–20**, and 180 got `SOLD_OUT`. The system never saw more than the admitted rate of hold attempts.
- **Per-user rate limiting** on holds is a token-per-minute counter.

### 7. Overbooking
- A cabin's `sell_limit` is `capacity × (1 + overbook%)`. For example, an 8-seat plane at 25% sells 10.
- **Seat-specific bookings can never exceed physical seats**, because each one needs a real seat row.
- **Unassigned-seat bookings** are bounded by the sell limit, and seats are assigned at check-in (handling denied boarding is out of scope).

### 8. External dependencies: circuit breaker
Partner fares come from a GDS through an adapter with an **800 ms timeout and a circuit breaker** (3 failures → open for 15 s → half-open trial). With the GDS hanging for 5 s, searches took 803, 803, 804, then **2 and 3 ms** once the circuit opened, still returning our own flights.

### 9. Cancellation, modification, airline cancellation
- **Customer cancel:** refund by fare rules (90% > 72 h, 75% > 24 h, 25% > 3 h, then 0), seats back on sale, counters adjusted.
- **Seat change:** lock the new seat, then swap atomically in one transaction.
- **Airline cancels a flight:** held bookings are released and confirmed ones get a full refund. Bookings mid-payment are compensated by the saga.
- **Audit:** every transition, payment step and seat change is written to `booking_events`.
- **Events:** published via the transactional outbox to a Redis Stream, which feeds notifications (email/SMS stub with retries and a DLQ).

## Run it

```bash
docker compose up -d --build       # postgres, redis, init (seed ~250 flights / 40k seats), search, booking, worker, mocks
# Port clash? PG_HOST_PORT=5437 docker compose up -d --build

npm install
npm test                           # pricing, seat layout, overbooking, refunds, quotes, circuit breaker
PG=postgres://flights:flights@localhost:5432/flights npm run demo   # end-to-end; re-runnable (uses untouched flights)
```

| Service | URL |
|---|---|
| Search | http://localhost:3202/flights/search?from=MAA&to=DEL&date=YYYY-MM-DD&pax=2 |
| Booking | http://localhost:3201 (`/users`, `/flights/:id/quote`, `/flights/:id/seats`, `/bookings/hold`, `/bookings/:id/pay`, …) |
| Mock gateway | http://localhost:4001/v1/stats. Test tokens: `tok_visa`, `tok_declined`, `tok_slow`, `tok_error` |
| Mock GDS | `POST http://localhost:4101/admin/mode {"mode":"ok|slow|down"}` |

### What the demo verifies (all passing, repeatable)
| Scenario | Result |
|---|---|
| Search twice | cache miss then hit; own flights + partner fares; dynamic prices and seats left |
| Quote → hold → pay | price locked from the signed quote, seat map shows HELD, then CONFIRMED with a PNR, and the confirmation email/SMS sent |
| **50 users, same seat, at once** | **1** HELD, 49 × 409 |
| Overlapping multi-seat requests | exactly one wins, nothing half-held |
| **Redis lock deleted** (failover) | the DB version check still refuses the second buyer |
| Double-click "Pay" (same key) | `[200, 409]`, the retry replays, **one** gateway charge |
| Declined card | 402, still HELD; second card → CONFIRMED |
| Hold with a 3 s TTL | search 166→164 seats, worker expires it, seats free again (166), paying refused |
| Gateway timeout (`tok_slow`) | 202 PAYMENT_PENDING; the reconciler finds the charge → CONFIRMED |
| Gateway 500, no charge | reconciler finds "never created" → back to HELD |
| **Paid, then the flight is cancelled** | the saga compensates: **refund** of the full amount, seat released, `REFUNDED_FAILED` |
| Cancel 6+ days out | 90% refund, seat back on sale |
| Change seat | 12B→12C atomically; an occupied seat gets 409 |
| Overbooking (8 seats, +25%) | 10 accepted, the 11th → SOLD_OUT |
| **Flash sale: 200 users, 20 seats** | waiting room drained at about 40/s; **exactly 20 holds (tickets 1–20)**, 180 SOLD_OUT |
| GDS hangs | 3 × 800 ms timeouts, then circuit OPEN: 2 ms searches |
| **Global invariants** (DB) | on every flight, cabin `held`/`sold` equal the active bookings, and every held/booked seat belongs to exactly one live booking |

### Bugs found while testing, fixed
- **Search day window shifted by 5.5 h.** `date AT TIME ZONE 'Asia/Kolkata'` converts via the session's UTC first, so a search for 3 Dec returned 4 Dec morning flights and missed 3 Dec morning ones. Fixed by casting to `timestamp` before applying the zone.
- **Waiting room stalled.** The worker's stream consumer used `XREADGROUP BLOCK` on the same Redis connection as every other loop. ioredis pipelines one connection, so each admission tick waited up to 2 s behind the blocking read, and only about 110 of 200 users were admitted within 30 s. Blocking readers now get a dedicated connection. (The email project's worker had the same issue and was fixed too.)

## Scaling notes
- **Shard the booking DB by `flight_id`** (or region). A booking touches one flight, so every hold, confirm and release stays on a single shard.
- **Search** scales independently: read replicas, Redis, and a search index (Elasticsearch) for filters such as price, time and airline.
- **The hot spot** is one flight's `cabin_inventory` row during a sale. The waiting room caps that rate. Beyond it, split the counter into buckets or move to a single-writer queue per hot flight.
- **The event stream** maps one-to-one onto Kafka topics (`booking-events`) for notifications and analytics.

## Not implemented / simplifications
- **GDS:** partner fares are search-only (not bookable through us), and there's no multi-city or round-trip.
- **Payments** run against a mock gateway: no 3-D Secure, no async payment webhooks (reconciliation polls instead), no fraud scoring.
- **Check-in and seat assignment** for overbooked unassigned bookings aren't built, and neither is denied-boarding compensation.
- **Single region**, and auth is an HMAC token.
