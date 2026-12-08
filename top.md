
Top System Design Problems (Most Asked)
1. Ride-Sharing Systems
Design Uber

Design Lyft

Concepts tested

Real-time location tracking (GPS streaming)

Matching riders with nearby drivers

Geo-spatial indexing

Handling millions of concurrent users

ETA calculation

Surge pricing


2. Video Streaming Platforms

Design Netflix

Design YouTube

Concepts tested

Video upload pipeline

Encoding and transcoding

CDN distribution

Adaptive bitrate streaming

Massive storage systems

3. Music Streaming Platforms
Design Spotify

Design Apple Music

Concepts tested

Music streaming pipelines

Recommendation systems

Playlist generation

Caching popular songs

Content delivery

4. Messaging / Chat Systems
Design WhatsApp

Design Facebook Messenger

Concepts tested

Real-time messaging

WebSockets

Message queues

Offline message storage

Delivery guarantees

5. Social Media Feed Systems
Design Twitter timeline

Design Instagram feed

Design Facebook newsfeed

Concepts tested

Feed ranking algorithms

Fan-out architecture

Write vs read heavy systems

Caching feeds

Graph data models

6. Infrastructure Building Blocks (asked on their own, and inside every other design)
Design a Rate Limiter

Design a Distributed Cache (Redis / Memcached)

Design a Key-Value Store (DynamoDB / Cassandra)

Design a Unique ID Generator (Snowflake)

Design a Distributed Message Queue (Kafka)

Concepts tested

Token bucket vs sliding window

Consistent hashing and virtual nodes

Replication, quorum reads/writes (N, R, W)

Eviction policies (LRU, LFU) and cache invalidation

Partitions, offsets, consumer groups, delivery guarantees

Where to see it here: rate-limiter (4 algorithms as Redis Lua scripts, fail-open fallback), key-value-store (consistent hashing, N/R/W quorums, vector clocks, hinted handoff), url-shortener (ID generator, cache), messaging (Kafka)


7. File Storage and Sync

Design Google Drive

Design Dropbox

Concepts tested

Chunking files and content-addressed storage (dedupe)

Metadata DB vs blob storage (S3)

Sync across devices, conflict resolution

Pre-signed upload/download URLs

Sharing and permissions

Where to see it here: Part 2 dropbox (content-defined chunking, SHA-256 dedupe, journal + long-poll sync, conflicted copies, versions)


8. Search and Typeahead

Design Search Autocomplete (Typeahead)

Design Google Search

Concepts tested

Trie / prefix index, top-K per prefix

Inverted index, ranking (TF-IDF, PageRank)

Precomputing results offline vs serving online

Caching hot prefixes

Where to see it here: typeahead (trie with top-K per node, stream roll-up, time decay, versioned snapshots hot-swapped), web-crawler (the crawl side), amazon and linkedin (Elasticsearch)


9. Notification System

Design a Notification Service (push, SMS, email)

Concepts tested

Fan-out to millions of devices

Priority queues, retries, deduplication

User preferences, rate limits per user, quiet hours

Third-party providers (APNs, FCM, Twilio) behind a queue

Where to see it here: notification-system (priority lanes, retries + DLQ, provider failover + circuit breaker, quiet hours, frequency caps), messaging (notification-worker), twitter and linkedin (notifier)


10. Payments and Money

Design a Payment System (Stripe)

Design a Digital Wallet

Concepts tested

Idempotency keys (never charge twice)

Double-entry ledger

Saga / reconciliation with the payment provider

Exactly-once effects on top of at-least-once delivery

Where to see it here: Part 2 payments (card vault + tokenization, PaymentIntent state machine, Stripe idempotency keys, database-enforced double-entry ledger, bank timeouts resolved by a reconciler, signed webhooks, payouts, settlement reconciliation), splitwise (ledger), amazon (payment webhooks), poker (double-entry chips)


11. Booking and Reservations

Design Ticketmaster (concert tickets)

Design a Hotel Booking System (Airbnb / Booking.com)

Concepts tested

Seat / room holds with expiry

Preventing double booking (locks, optimistic concurrency)

Virtual waiting room for flash sales

Where to see it here: Part 2 ticketmaster (atomic seat holds in Redis Lua, waiting room, Postgres as the final arbiter), Part 2 airbnb (date-range exclusion constraint, geohash search with availability, holds, instant book vs request-to-book, cancellation policies, double-blind reviews), flight-booking


12. Proximity and Location Services

Design Yelp / Nearby Places

Design Find My Friends

Concepts tested

Geohash, quadtree, S2 / H3 cells

Read-heavy static data vs write-heavy moving data

Where to see it here: google-maps (geohash), uber (Redis GEO), doordash (H3)


13. Leaderboards and Counting

Design a Real-time Leaderboard (gaming)

Design Top-K / Trending (heavy hitters)

Design Ad Click Aggregation

Concepts tested

Redis sorted sets

Count-Min Sketch, approximate counting

Stream processing with windows (tumbling, sliding), late events

Lambda vs Kappa architecture

Where to see it here: poker (Redis leaderboard), twitter (trending hashtags), youtube (view counters)


14. Monitoring and Logging

Design a Metrics Monitoring and Alerting System (Prometheus / Datadog)

Design a Distributed Logging System (ELK)

Concepts tested

Time-series storage, downsampling, retention

Push vs pull collection

Alert rules without alert storms


15. Job Scheduling and Workflows

Design a Distributed Job Scheduler (cron at scale)

Design a Code Judge (LeetCode)

Concepts tested

Leases and at-least-once execution

Delayed queues, retries with backoff

Sandboxing untrusted code

Where to see it here: web-crawler (leases, delayed retries), Part 2 llm-chat (leases with fencing tokens, requeue on expiry, priority queues), netflix and youtube (transcoding DAG workers)


16. Music Streaming

Design Spotify

Concepts tested

Audio chunks over a CDN, offline downloads

Playlists and listening history at scale

Recommendations (collaborative filtering)

Where to see it here: netflix (streaming + CDN), instagram (matrix factorization)


17. Trading and Financial Systems

Design a Stock Exchange / Order Matching Engine

Design a Stock Trading App (Robinhood / Zerodha)

Concepts tested

Order book, price-time priority matching

Single-threaded deterministic engine + event log

Ultra-low latency, sequencing, replay

Broker risk checks (buying power, no shorting), idempotent orders, real-time quotes to millions of phones

Where to see it here: Part 2 trading (price-time priority engine, sequencer + journal replayed after kill -9, buying-power holds, collared market orders, self-trade prevention, conflated SSE quotes), poker (deterministic event-sourced engine, one actor per table)


18. AI / LLM Systems

Design ChatGPT (an LLM chat service)

Design an LLM inference / serving platform

Concepts tested

Token streaming (SSE) that survives disconnects; resumable with Last-Event-ID

GPU scheduling: priority tiers, admission control (429 + Retry-After), continuous batching slots

KV-cache (prefix) reuse and affinity routing; prefill vs decode cost

Context window management (truncation, summarization), conversation branches

Worker failure mid-generation: leases, fencing tokens, resume; per-user token quotas and metering

Where to see it here: Part 2 llm-chat (mock GPU workers or Claude, all of the above with kill -9 and freeze tests)
