# Typeahead / Search Autocomplete

Runnable implementation of the "design search autocomplete" problem. As the user types, show the
top 10 most popular queries that start with what they've typed so far. It must answer **every keystroke**
fast, and pick up new trends within minutes.

- **Stack:** Node.js 22 + Express, Redis (query log stream, trie snapshots, pub/sub), PostgreSQL (daily counts)
- **Scale target:** 10M daily users × ~10 searches × ~20 keystrokes ≈ **2B suggest requests/day**
  (~25K/s, 50K+/s at peak), p99 < 100 ms end to end. Writes are tiny in comparison (~100M searches/day).

## Architecture

```
  WRITE PATH (searches, async)                          READ PATH (keystrokes, hot)

  POST /search ──► search-api ──XADD──► [stream: queries]       GET /suggest?q=how%20to%20c
                       │                     │                          │
                       │ recent:{user}       │ XREADGROUP (batches)     ▼   browser / CDN cache (60 s)
                       ▼                     ▼                     ┌───────────┐  ┌───────────┐
                    [Redis]            aggregator ── upsert ──►   │ suggest-1 │  │ suggest-2 │
                                       (leader)      daily counts │  in-memory│  │  in-memory│
                                           │        [Postgres]    │  trie     │  │  trie     │
                                           │  every 8 s: decayed  └─────▲─────┘  └─────▲─────┘
                                           │  scores -> build trie      │  GET trie:{v}│
                                           └─► SET trie:{v} (gzip) ─────┴──────────────┘
                                               SET trie:current = v,  PUBLISH trie:updated
```

| Design component | Code |
|---|---|
| Trie with precomputed top-K per node, (de)serialization | [src/shared/trie.js](src/shared/trie.js) |
| Normalization, blocklist matching, time-decayed score | [src/shared/text.js](src/shared/text.js) |
| Search API: query log + recent searches, admin blocklist | [src/search-api/server.js](src/search-api/server.js) |
| Aggregator: stream roll-up, trie build, versioned publish, leader lease | [src/aggregator/worker.js](src/aggregator/worker.js) |
| Suggest server: hot swap, personalization, caching headers | [src/suggest/server.js](src/suggest/server.js) |
| Schema + seed data (2,000 queries with a Zipf distribution over 30 days) | [scripts/schema.sql](scripts/schema.sql), [scripts/init.js](scripts/init.js) |

## Key design decisions

**Separate the read path from the write path.** Keystrokes outnumber searches about 20 to 1 and
need answers in milliseconds. Searches only need to influence suggestions *eventually*. So the
read path never touches a database. It reads a trie held in memory, rebuilt offline from the
logged searches. Suggestions are a few seconds to a few minutes stale, and nobody notices.

**Trie with the top K stored in every node.** A plain trie answers "top 10 for `h`" by walking
every query under `h`, which can be millions. Here each node stores its own top 10, computed
bottom-up at build time. A lookup is O(length of prefix) and needs no sorting at request time. The
cost is memory: K entries per node. That is why the path is cut at 30 characters (`maxPrefixLen`):
nobody types 30 characters before picking a suggestion. The unit test checks the precomputed
answers against brute force on 2,000 random queries.

**Aggregate before writing.** Logging each search as a database row would be 100M inserts a day.
Searches go into a Redis **stream**. The aggregator reads batches of up to 2,000 with a consumer group,
counts them in memory, and does **one upsert per distinct query per day**. A trending query
searched 2,500 times in the demo costs a handful of writes. The consumer group plus `XACK` after
the upsert gives at-least-once processing (a crash replays the batch, which can double-count a
little; acceptable for popularity).

**Ranking: time decay, not all-time counts.** `score = Σ count × 0.5^(age_days / 7)`. A query's
weight halves every 7 days, so old fads fade and new trends can climb. In the demo, the "ice bucket
challenge" fad has 9,000 searches from 4 weeks ago, and it ranks *below* a steady query with 7,500.
Queries with a score below 3 are dropped: too rare to be useful, and suggesting a query only one
person ever typed can leak private information.

**Build offline, publish a version, swap atomically.** The aggregator builds a new trie,
gzips it (≈14 KB here, typically ~GBs at real scale), stores it as `trie:{version}`, *then*
points `trie:current` at it and publishes `trie:updated`. Each suggest server downloads it in the
background and swaps a single reference. Requests in flight finish on the old version and new ones
use the new one. There is no lock and no downtime: the demo sends 10,000+ requests during a rebuild with 0
errors. Servers refuse to go back to an older version, and a 30 s poll covers lost pub/sub messages.

**One builder: leader lease.** Several aggregator replicas can run for availability, but only
the holder of the Redis lease `aggregator:leader` (SET NX PX) builds. If it dies, the lease expires and another takes over.

**Blocklist at build time *and* serve time.** Offensive and illegal queries are removed when the
trie is built. An emergency block (`POST /admin/blocklist`) can't wait for a rebuild, so it is
published to every suggest server and also filtered at request time. In the demo, a query disappears from both
servers within milliseconds. Words are matched whole, so blocking "ass" doesn't hide "class".

**Personalization without killing the cache.** Anonymous suggestions are the same for everyone, so
they are returned with `Cache-Control: public, max-age=60`. Browsers and the CDN then absorb most
keystrokes: everyone typing "how to" in the same minute gets one cached answer. With a `userId`,
the user's own recent matching searches (a Redis list, last 20) come first, and the response is
`private, no-store` so a shared cache never serves one user's history to another.

**Client side matters as much as the server:** debounce (~100 ms), cache each prefix in the browser,
cancel stale requests (if a reply for `how t` arrives after `how to`, drop it), and when the list for
`how` is shorter than K, filter it locally for `how ` without calling the server.

## Run it

```bash
docker compose up -d --build     # postgres :5460, redis :6411, search-api :3401, suggest :3402 :3403
npm install && npm test          # trie top-K vs brute force, normalization, blocklist, decay
npm run demo                     # end-to-end, every step asserts (~40 s, re-runnable)
docker compose down -v
```

Try it by hand:
```bash
curl 'localhost:3402/suggest?q=how%20to%20c'
curl -X POST localhost:3401/search -H 'content-type: application/json' -d '{"q":"how to cook rice","userId":"me"}'
curl 'localhost:3402/suggest?q=how&userId=me'          # your search first, source: personal
docker compose logs -f aggregator                      # watch trie builds
```

## Bugs found while building it

- **Trie builds took 3 s instead of 60 ms.** The aggregator's `XREADGROUP ... BLOCK 1000` and the
  build's `SET`/`PUBLISH` shared one Redis connection. Redis runs a connection's commands in order,
  so each build command waited up to 1 s behind the blocking read. Fix: blocking reads get their
  own connection ([worker.js](src/aggregator/worker.js)). The same rule applies to `SUBSCRIBE`,
  which is why the suggest server has a separate `sub` connection.

## Scaling notes

- **Memory:** the top 10M queries × ~30-character paths × 10 entries per node is tens of GB. Options:
  keep only queries above a score threshold, store query IDs instead of strings in node lists, or
  **shard by prefix range** (`a–f`, `g–m`, …) with a router. Shard by the first two characters
  to avoid the hot-spot on `s` and `c`.
- **Ingestion at scale:** Kafka instead of a Redis stream, and **sample**: logging 1 in 10 searches
  gives the same ranking at a tenth of the cost.
- **Freshness:** a daily batch build (MapReduce/Spark over the logs) plus a small real-time trie
  for the last hour, merged at serve time, gives "trending now" without rebuilding the big trie.
- **Multi-region:** build once and push the snapshot to object storage. Every region's suggest servers
  download it; each region can add local trends.

## Not implemented / simplifications

- **Fuzzy matching / typo tolerance** ("hwo to"). Needs edit-distance search over the trie or n-gram indexes.
- **Multi-language and transliteration**, and matching in the middle of the query ("cook" -> "how to cook rice")
  would need an inverted index of words, not only prefixes.
- **Trie rebuilt from scratch** each time (fine for 2,000 queries, too slow for 10M). Real systems
  build incrementally, or rebuild daily and patch in between.
- **Single Postgres, single Redis.** At scale the counts live in a warehouse and snapshots in object storage.
