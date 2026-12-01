// Places / "near me" search.
//
//   1. pick the geohash precision whose cells are at least `radius` wide/tall
//   2. centre cell + 8 neighbours covers the whole circle (no misses across cell edges)
//   3. SQL: geohash LIKE ANY ('tdr1v%', ...)  -> B-tree prefix range scans (text_pattern_ops)
//   4. exact haversine filter (cells are squares, the query is a circle)
//   5. sort by distance or rating; cache the result in Redis (keyed by cell + filters)
//
//   GET /places/nearby?lat=&lon=&radius=1000&category=cafe&q=&sort=distance|rating&limit=20
//   GET /places/:id
import express from 'express';
import { config } from '../shared/config.js';
import { createPg, createRedis, retry } from '../shared/clients.js';
import { coveringCells, geohashEncode, haversine } from '../shared/geo.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const app = express();
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);

app.get('/health', (_req, res) => res.json({ ok: true }));

app.get('/places/nearby', wrap(async (req, res) => {
  const lat = Number(req.query.lat);
  const lon = Number(req.query.lon);
  const radius = Math.min(Number(req.query.radius ?? 1000), config.places.maxRadius);
  const category = req.query.category ? String(req.query.category) : null;
  const q = req.query.q ? String(req.query.q).toLowerCase() : null;
  const sort = req.query.sort === 'rating' ? 'rating' : 'distance';
  const limit = Math.min(Number(req.query.limit ?? 20), 100);
  if (!Number.isFinite(lat) || !Number.isFinite(lon) || Math.abs(lat) > 90 || Math.abs(lon) > 180 || !(radius > 0)) {
    return res.status(400).json({ error: 'lat, lon and a positive radius required' });
  }

  const { precision, cells } = coveringCells(lat, lon, radius);
  // Cache key: snap the point to a fine cell (~5 m) so nearby identical requests share results.
  const key = `nearby:${geohashEncode(lat, lon, 9)}:${radius}:${category}:${q}:${sort}:${limit}`;
  const cached = await redis.get(key);
  if (cached) return res.json({ ...JSON.parse(cached), cache: 'hit' });

  const { rows } = await pool.query(
    `SELECT place_id, name, category, lat, lon, rating, geohash FROM places
      WHERE geohash LIKE ANY ($1)
        AND ($2::text IS NULL OR category = $2)
        AND ($3::text IS NULL OR lower(name) LIKE '%' || $3 || '%')`,
    [cells.map((c) => `${c}%`), category, q]);
  const results = rows
    .map((p) => ({ ...p, distance_m: Math.round(haversine(lat, lon, p.lat, p.lon)) }))
    .filter((p) => p.distance_m <= radius)
    .sort(sort === 'rating' ? (a, b) => b.rating - a.rating || a.distance_m - b.distance_m : (a, b) => a.distance_m - b.distance_m);
  const body = {
    query: { lat, lon, radius, category, q, sort },
    index: { geohash_precision: precision, cells, candidates_scanned: rows.length, matched: results.length },
    results: results.slice(0, limit),
  };
  await redis.set(key, JSON.stringify(body), 'EX', config.places.cacheTtlSeconds);
  res.json({ ...body, cache: 'miss' });
}));

app.get('/places/:id', wrap(async (req, res) => {
  const p = (await pool.query('SELECT * FROM places WHERE place_id = $1', [req.params.id])).rows[0];
  if (!p) return res.status(404).json({ error: 'not found' });
  res.json(p);
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  console.error('[places]', err);
  res.status(500).json({ error: 'internal error' });
});
app.listen(config.port, () => console.log(`[places] :${config.port}`));
