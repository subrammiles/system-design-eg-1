// Location service: ingests GPS pings from phones/vehicles.
//
//   noise filter   drop fixes with poor accuracy, and "teleports" (implied speed > 180 km/h
//                  from the last accepted fix of that device) - GPS multipath glitches
//   live position  Redis GEO set (GEOADD) - "who is near this point" in < 1 ms
//   stream         every accepted fix -> Redis Stream "gps" (Kafka in production, partitioned by
//                  device) -> traffic stream processor
//
//   POST /location        {device_id, lat, lon, ts?, accuracy?}
//   POST /location/batch  {points: [...]}           (apps batch fixes to save battery)
//   GET  /location/nearby?lat=&lon=&radius=           live devices nearby (GEOSEARCH)
import express from 'express';
import { config } from '../shared/config.js';
import { createRedis } from '../shared/clients.js';
import { haversine } from '../shared/geo.js';

const redis = createRedis();
const app = express();
app.use(express.json({ limit: '1mb' }));
const stats = { accepted: 0, rejected_accuracy: 0, rejected_jump: 0, rejected_invalid: 0 };

async function ingest(points) {
  const results = [];
  const pipe = redis.pipeline();
  const lastKeys = [...new Set(points.map((p) => `gps:last:${p.device_id}`))];
  const lasts = new Map((await Promise.all(lastKeys.map((k) => redis.hgetall(k)))).map((v, i) => [lastKeys[i], v]));
  for (const p of points) {
    const ts = Number(p.ts ?? Date.now());
    if (!p.device_id || !Number.isFinite(p.lat) || !Number.isFinite(p.lon) || Math.abs(p.lat) > 90 || Math.abs(p.lon) > 180) {
      stats.rejected_invalid++;
      results.push({ accepted: false, reason: 'invalid' });
      continue;
    }
    if ((p.accuracy ?? 0) > config.gps.maxAccuracyMeters) {
      stats.rejected_accuracy++;
      results.push({ accepted: false, reason: `accuracy ${p.accuracy} m too poor` });
      continue;
    }
    const last = lasts.get(`gps:last:${p.device_id}`);
    if (last?.lat) {
      const dt = (ts - Number(last.ts)) / 1000;
      const d = haversine(Number(last.lat), Number(last.lon), p.lat, p.lon);
      if (dt <= 0) {
        results.push({ accepted: false, reason: 'out of order' });
        continue;
      }
      const kmh = (d / dt) * 3.6;
      if (kmh > config.gps.maxSpeedKmh && d > 50) {
        stats.rejected_jump++;
        results.push({ accepted: false, reason: `jump of ${Math.round(d)} m in ${dt}s (${Math.round(kmh)} km/h) - GPS glitch` });
        continue;
      }
    }
    const fix = { lat: p.lat, lon: p.lon, ts };
    lasts.set(`gps:last:${p.device_id}`, fix);
    pipe.hset(`gps:last:${p.device_id}`, fix).expire(`gps:last:${p.device_id}`, 600);
    pipe.geoadd('live:devices', p.lon, p.lat, p.device_id);
    pipe.xadd('gps', 'MAXLEN', '~', 200000, '*', 'd', p.device_id, 'lat', p.lat, 'lon', p.lon, 'ts', ts);
    stats.accepted++;
    results.push({ accepted: true });
  }
  await pipe.exec();
  return results;
}

app.get('/health', (_req, res) => res.json({ ok: true, stats }));
app.post('/location', async (req, res, next) => {
  try { res.json((await ingest([req.body ?? {}]))[0]); } catch (err) { next(err); }
});
app.post('/location/batch', async (req, res, next) => {
  try {
    const r = await ingest(req.body?.points ?? []);
    res.json({ accepted: r.filter((x) => x.accepted).length, rejected: r.filter((x) => !x.accepted).length, results: r });
  } catch (err) { next(err); }
});
app.get('/location/nearby', async (req, res, next) => {
  try {
    const hits = await redis.geosearch('live:devices', 'FROMLONLAT', Number(req.query.lon), Number(req.query.lat),
      'BYRADIUS', Number(req.query.radius ?? 500), 'm', 'ASC', 'COUNT', 50, 'WITHDIST');
    res.json(hits.map(([device, dist]) => ({ device_id: device, distance_m: Math.round(Number(dist)) })));
  } catch (err) { next(err); }
});
// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  console.error('[location]', err);
  res.status(500).json({ error: 'internal error' });
});
app.listen(config.port, () => console.log(`[location] :${config.port}`));
