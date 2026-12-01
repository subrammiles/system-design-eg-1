# Maps System (Google Maps-style)

Runnable implementation of the Google Maps design. Its features are:
- **"near me"** place search;
- **navigation** with turn-by-turn directions;
- **real-time traffic** built from GPS probes;
- **live location tracking**;
- **map tiles** behind a CDN cache.

| Feature | Technique (from the design) |
|---|---|
| Near me | Geohash prefix index (B-tree) + exact distance filter + Redis cache |
| Routing | A* (and Dijkstra for comparison) over an in-memory road graph; shortest vs fastest |
| Traffic | GPS stream → map matching → per-segment speeds (stream processor) |
| Maps | 256×256 PNG tiles `/tiles/{z}/{x}/{y}.png`, rendered lazily, cached at the "CDN" |
| Navigation | WebSocket: progress, off-route rerouting, traffic rerouting, arrival |

There's no real map data offline, so `src/shared/cityGen.js` builds a deterministic synthetic
city (seed 42) around Bengaluru's coordinates:
- a 41×41 street grid of about 10 km × 10 km, giving **1,677 intersections and 5,266 directed road segments**;
- road classes: boulevards (70 km/h), arterials (50 km/h, including MG Road) and residential streets (30 km/h, some one-way, some blocks missing);
- only the strongly connected core is kept;
- **5,000 places** in 8 categories.

## Architecture

```
 browser / app
   │                         ┌──────── nginx gateway (rate limit, routing, CDN tile cache) ────────┐
   ├─ /places/nearby ───────►│ places   geohash cells ─► PostgreSQL prefix scan ─► haversine ─► Redis│
   ├─ /route, /traffic ─────►│ routing  in-memory graph · A* · live speeds · Redis route cache      │
   ├─ ws /navigate ─────────►│ routing  progress · off-route / traffic reroute · arrival            │
   ├─ /tiles/{z}/{x}/{y} ───►│ tiles    PNG rasterizer (roads, places) ── cached 1 day              │
   ├─ /traffic-tiles/... ───►│ tiles    live congestion overlay ── cached 10 s                      │
   └─ /location ────────────►│ location noise filter ─► Redis GEO (live positions) ─► Redis Stream  │
                             └──────────────────────────────────────────────────────────────────┬─┘
 simulator: 200 vehicles × 1 GPS fix/s ──► /location/batch                                       │
 traffic processor ◄── stream "gps" (Kafka in prod) ── map-match ─► EWMA speed/segment ─► Redis ─┘─► routing, tiles
```

| Component | Code |
|---|---|
| Geohash (encode, neighbours, circle covering), polyline, tile math | [src/shared/geo.js](src/shared/geo.js) |
| Road graph: CSR adjacency, A*/Dijkstra, spatial grid, map matching | [src/shared/graph.js](src/shared/graph.js) |
| Near-me search | [src/places/server.js](src/places/server.js) |
| Routing + navigation (WebSocket) | [src/routing/server.js](src/routing/server.js) |
| Location ingest + GPS noise filter | [src/location/server.js](src/location/server.js) |
| Traffic stream processor | [src/traffic/worker.js](src/traffic/worker.js) |
| Tile rendering (PNG encoder, no image libs) | [src/tiles/](src/tiles/) |
| Gateway / CDN / web viewer | [gateway/](gateway/) |
| City generator, probe-vehicle simulator | [src/shared/cityGen.js](src/shared/cityGen.js), [src/simulator/sim.js](src/simulator/sim.js) |

## Key design decisions

### Near me: geohash
- **Encoding:** a geohash interleaves longitude and latitude bits (a Z-order curve) into base32. Nearby points share a prefix, so a **cell is a prefix range on an ordinary B-tree index** (`geohash text_pattern_ops`, queried with `geohash LIKE 'tdr1v%'`).
- **Covering cells:** the query covers the circle's bounding box with **every intersecting cell at the finest precision that needs ≤ 24 cells**, then filters by exact haversine distance.
  - Checking only the cell that contains the user is the classic bug: a café 10 m away across a cell edge is missed.
  - The tests probe 10,000 random points and the demo checks a query point *on* a cell edge; both match a brute-force full scan exactly.
- **Precision matters.** My first version used the simpler "centre cell + 8 neighbours" rule. That forces cells at least as large as the radius: 4.9 km cells for an 800 m search, scanning **955 rows to find 16**. Box covering at precision 6 scans **45** for the same 16, 21× fewer.
- **Caching:** results are cached in Redis by a ~5 m cell plus the filters.

### Routing: A* on an in-memory graph
- **Graph storage:** the graph is stored in PostgreSQL (the "graph DB") and held in RAM by each routing instance as **CSR arrays**, a few hundred KB.
- **A\*:** `f(n) = g(n) + h(n)`, with `h` = straight-line distance ÷ maximum road speed for *fastest*, or the plain distance for *shortest*. The heuristic is admissible, so A* returns **exactly Dijkstra's optimum** (checked over 40 random pairs) while exploring 615 nodes vs 1,470 on a cross-town trip.
- **Live traffic:** edge cost is `length ÷ live speed`. Live speed is capped at the limit so the heuristic stays admissible.
- **Respects one-ways:** one test street is 256 m with the flow and 745 m against it, going around the block.
- **Output:** distance, a traffic ETA vs a free-flow ETA, Google's **encoded polyline** format, and **turn-by-turn steps** (consecutive segments of one road merged; turn direction from the bearing change).
- **Cache:** routes are cached in Redis keyed by `(from node, to node, mode, traffic version)`, so a cached route can never be older than the traffic it was computed with.

### Traffic: GPS stream → map matching → segment speed
- **Ingest:** the location service drops fixes with poor accuracy and "teleports" (an implied speed over 180 km/h). It stores the live position in **Redis GEO** and appends to the `gps` stream.
- **Speed is measured over a ~5 s window of fixes**, not between consecutive 1 s fixes. With about 4 m of GPS noise, a single interval's speed is off by up to ±20 km/h, which made a car crawling at 8 km/h read as 25 km/h; I found this while testing jam detection.
- **Map matching** snaps a fix to the nearest segment *whose direction agrees with the heading*, so the two carriageways of a road get separate speeds.
- **Per-segment speed** is an exponentially weighted moving average, flushed to Redis every 2 s. Routing and tiles refresh from it every 2 s.
- **Result:** the demo's MG Road accident is detected within **10–11 s**, and new routes avoid it.

### Navigation (WebSocket)
- The client streams fixes. The server finds the position along the route in a window ahead of the last position, so it never jumps backwards.
- It sends `progress` messages: remaining distance, a **traffic-aware ETA** and the next instruction.
- **Off route:** two consecutive fixes more than 40 m from the route trigger `rerouted` from where the driver actually is. A single noisy fix doesn't.
- **Traffic:** a periodic re-check reroutes when a new route saves at least 15% and 60 s. In the demo it fires mid-navigation when the jam appears ("new route saves 594 s").
- **Arrival** is decided after the position update, once less than 25 m remains.

### Tiles and the CDN
- **The tile service rasterizes** roads by class and places at zoom ≥ 16 into a 256×256 RGBA buffer, then encodes the **PNG by hand** (IHDR + zlib IDAT + CRC32).
- **Base tiles** are `Cache-Control: public, max-age=86400, immutable`.
- **The traffic overlay** (green / amber / red) is `max-age=10`.
- **nginx stands in for the CDN**, with `proxy_cache_lock`: 30 simultaneous requests for a cold tile cause **one** render, and the rest are cache hits.

### Gateway
nginx routes `/places`, `/route`, `/traffic`, `/navigate` (WebSocket upgrade), `/location` and
`/tiles`. It rate-limits the APIs at 20 req/s per IP with a burst of 40 (429 beyond that), and
serves the web viewer.

## Run it

```bash
docker compose up -d --build        # postgres, redis, init (city), places, routing, location, traffic, tiles, simulator, gateway
# Port clash? PG_HOST_PORT=5438 GATEWAY_HOST_PORT=8088 docker compose up -d --build

npm install
npm test                            # geohash coverage, polyline, tile math, A* = Dijkstra, one-ways, map matching
PG=postgres://maps:maps@localhost:5432/maps npm run demo     # end-to-end (~2 min: waits for real traffic detection)
```

**Web map: http://localhost:8088/**
- Click twice for a route.
- Search places near the map centre.
- Toggle the MG Road jam and watch the traffic layer turn red.

API examples:

```bash
curl 'localhost:8088/places/nearby?lat=12.9716&lon=77.5946&radius=800&category=cafe'
curl 'localhost:8088/route?from=12.95,77.57&to=12.99,77.62&mode=fastest'
curl 'localhost:8088/traffic/segments?road=MG%20Road'
curl -XPOST localhost:8088/sim/jam -H 'content-type: application/json' -d '{"on":true}'
```

### What the demo verifies (all passing, 3 consecutive runs)
| Scenario | Result |
|---|---|
| Cafés within 800 m | Identical to a brute-force scan; precision-6 cells, 45 of 5,000 rows scanned; repeat query is a Redis cache hit |
| Query point exactly on a geohash cell edge | Matches brute force, including results across the edge |
| A* vs Dijkstra | Same optimal ETA; 615 vs 1,470 nodes explored |
| Fastest vs shortest | 10.5 km in 9.5 min via the main roads vs 9.4 km in 17.4 min via residential streets |
| One-way street | 256 m with the flow, 745 m against it |
| MG Road accident (8 km/h) | Detected in 10–11 s; the route switches to a detour; a navigating driver gets `rerouted: traffic` |
| Navigation | Remaining distance and ETA update; a wrong turn (two fixes 130 m off) triggers a reroute; following it reaches `arrived` |
| GPS glitches | A 2.2 km jump in 1 s (7,950 km/h) and a 120 m-accuracy fix are rejected |
| Cold tile × 30 concurrent | Rendered once, then HIT |
| 120 requests at once | About 41 served, the rest 429 |

### Issues found while building, fixed
- **A correctness check on myself:** two "expected" constants in my tests (a geohash and a tile y) were wrong from memory. An independent Python implementation confirmed the code was right.
- **Coarse covering:** the 3×3-neighbour cell rule scanned 21× more rows than needed (see above).
- **Noisy speeds:** single-interval GPS speeds were too noisy to detect slow traffic; I moved to windowed speed and heading.
- **Missing arrival:** navigation arrival was never sent, because the check ran before the position update.

## Scaling notes
- **Geo-sharding:** shard places, the road graph and the traffic processors by region (for example S2 or H3 cells, or country). A route request goes to the region that contains it; cross-region trips use a coarser highway graph.
- **Faster routing:** continental graphs need preprocessing such as Contraction Hierarchies or CRP. A* alone is fine at city scale; it took about 10 ms here.
- **Traffic at scale:** a Kafka topic partitioned by device feeding Flink or Spark streaming, with historical speed profiles per segment and time of day as the prior.
- **Tiles:** pre-render popular zooms; serve vector tiles to modern clients; use a CDN with long TTLs and a version in the URL.

## Not implemented / simplifications
- **No real map data**, and no geocoding or address search; the synthetic grid stands in for an OpenStreetMap import.
- **Stale traffic** isn't decayed toward historical speeds: a segment's last measured speed stays in effect until new probes pass (up to 10 min). Production systems blend in historical speeds as data ages.
- **Raster tiles**, not vector tiles.
- **No turn restrictions or turn costs**, and no transit or walking modes.
- **One traffic-processor instance:** in production it would be Kafka-partitioned by device.
