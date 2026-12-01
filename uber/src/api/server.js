// API service (Cab Request / Rider / Driver / Trip / Pricing / Rating endpoints).
//
//   POST /users                                {name, role: RIDER|DRIVER, vehicle_type?, plate?, payment_token?}
//   POST /drivers/me/online {lat, lon} | /drivers/me/offline
//   GET  /estimate?pickup=lat,lon&drop=lat,lon&vehicle_type=MINI   fare + surge + signed upfront quote
//   POST /rides             Idempotency-Key    {pickup, drop, vehicle_type, quote_token}
//   GET  /rides/:id                            status, driver, ETA, fare
//   POST /rides/:id/cancel                     rider cancels (fee if the driver was en route 2+ min)
//   POST /rides/:id/arrived | /start | /complete | /driver-cancel      (driver)
//   POST /rides/:id/rating  {stars, comment}   GET /rides/:id/ratings  (blind until both rated or 24 h)
//   POST /rides/schedule    {pickup, drop, vehicle_type, pickup_at}
//   GET  /me/rides                             active (PostgreSQL) + archived (Cassandra)
//   POST /me/settle         {payment_token}    pay an outstanding balance (unblocks requests)
//   POST /recover/trip      {digest}           data-centre failover: rebuild a trip from the driver's phone
//   GET  /surge?lat=&lon= | /surge/map         GET /nearby-drivers?lat=&lon=&radius=
//   GET  /traces/:id                           a ride's path across services
import express from 'express';
import { randomBytes } from 'node:crypto';
import { issueToken, verifyToken } from '../shared/auth.js';
import { config } from '../shared/config.js';
import { createCassandra, createPg, createRedis, loadGraph, retry, tracer, withTx } from '../shared/clients.js';
import { openDigest } from '../shared/rules.js';
import { ApiError, RideService } from '../shared/rides.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const redis = createRedis();
const cass = createCassandra();
await retry('cassandra', () => cass.connect());
const graph = await loadGraph(pool);
const trace = tracer(redis, 'api');
const rides = new RideService({ pool, redis, graph, trace });

const app = express();
app.use(express.json({ limit: '64kb' }));
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
const point = (s) => {
  const [lat, lon] = String(s ?? '').split(',').map(Number);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) throw new ApiError(400, 'BAD_POINT', 'points are "lat,lon"');
  return { lat, lon };
};
const asPoint = (p) => {
  if (!Number.isFinite(p?.lat) || !Number.isFinite(p?.lon)) throw new ApiError(400, 'BAD_POINT', 'pickup/drop need lat and lon');
  return { lat: p.lat, lon: p.lon };
};

// Trace id: from the gateway (X-Request-Id) or a fresh one.
app.use((req, _res, next) => {
  req.traceId = req.get('x-request-id') ?? randomBytes(8).toString('hex');
  next();
});
app.get('/health', (_req, res) => res.json({ ok: true }));

async function auth(req, _res, next) {
  try {
    const id = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
    req.user = id ? (await pool.query('SELECT * FROM users WHERE user_id = $1', [id])).rows[0] : null;
    if (!req.user) throw new ApiError(401, 'UNAUTHORIZED', 'valid token required');
    next();
  } catch (err) {
    next(err);
  }
}
const driverOnly = (req, _res, next) => next(req.user.role === 'DRIVER' ? undefined : new ApiError(403, 'DRIVERS_ONLY', 'drivers only'));

// ---------------------------------------------------------------- users & drivers
app.post('/users', wrap(async (req, res) => {
  const { name, role = 'RIDER', vehicle_type: vt = 'MINI', plate, payment_token: tok = 'tok_visa' } = req.body ?? {};
  if (!name || !['RIDER', 'DRIVER'].includes(role)) throw new ApiError(400, 'BAD_USER', 'name and role (RIDER|DRIVER) required');
  const id = `${role === 'DRIVER' ? 'drv' : 'rdr'}_${randomBytes(5).toString('hex')}`;
  await withTx(pool, async (c) => {
    await c.query('INSERT INTO users (user_id, name, role, payment_token) VALUES ($1, $2, $3, $4)', [id, name, role, role === 'RIDER' ? tok : null]);
    if (role === 'DRIVER') await c.query('INSERT INTO drivers (driver_id, vehicle_type, plate) VALUES ($1, $2, $3)', [id, vt, plate ?? `KA-01-${randomBytes(2).toString('hex').toUpperCase()}`]);
  });
  res.status(201).json({ user_id: id, name, role, token: issueToken(id, config.authSecret) });
}));

app.post('/drivers/me/online', auth, driverOnly, wrap(async (req, res) => {
  const { lat, lon } = asPoint(req.body);
  const d = (await pool.query(`UPDATE drivers SET status = 'AVAILABLE' WHERE driver_id = $1 AND status = 'OFFLINE' RETURNING *`, [req.user.user_id])).rows[0]
    ?? (await pool.query('SELECT * FROM drivers WHERE driver_id = $1', [req.user.user_id])).rows[0];
  const acceptance = d.offers_received ? d.offers_accepted / d.offers_received : 1;
  await redis.multi()
    .hset(`driver:${req.user.user_id}`, { status: d.status, vehicle_type: d.vehicle_type, rating: req.user.rating_avg, acceptance: acceptance.toFixed(3),
      idle_since: d.last_trip_ended ? new Date(d.last_trip_ended).getTime() : Date.now(), lat, lon, ts: Date.now() })
    .geoadd(`geo:${config.region}`, lon, lat, req.user.user_id)
    .exec();
  res.json({ driver_id: req.user.user_id, status: d.status });
}));

app.post('/drivers/me/offline', auth, driverOnly, wrap(async (req, res) => {
  const r = await pool.query(`UPDATE drivers SET status = 'OFFLINE' WHERE driver_id = $1 AND status = 'AVAILABLE' RETURNING status`, [req.user.user_id]);
  if (!r.rowCount) throw new ApiError(409, 'ON_TRIP', 'finish the current trip first');
  await redis.multi().hset(`driver:${req.user.user_id}`, 'status', 'OFFLINE').zrem(`geo:${config.region}`, req.user.user_id).exec();
  res.json({ status: 'OFFLINE' });
}));

// ---------------------------------------------------------------- pricing
app.get('/estimate', wrap(async (req, res) => res.json(await rides.estimate(point(req.query.pickup), point(req.query.drop), req.query.vehicle_type ?? 'MINI'))));
app.get('/surge', wrap(async (req, res) => res.json({ surge: await rides.surgeAt(Number(req.query.lat), Number(req.query.lon)) })));
app.get('/surge/map', wrap(async (_req, res) => res.json(await redis.hgetall(`surge:${config.region}`))));

app.get('/nearby-drivers', wrap(async (req, res) => {
  const hits = await redis.geosearch(`geo:${config.region}`, 'FROMLONLAT', Number(req.query.lon), Number(req.query.lat), 'BYRADIUS', Number(req.query.radius ?? 2000), 'm', 'ASC', 'COUNT', 30, 'WITHDIST');
  const states = await Promise.all(hits.map(([id]) => redis.hget(`driver:${id}`, 'status')));
  res.json(hits.map(([id, dist], i) => ({ driver_id: id, distance_m: Math.round(Number(dist)), status: states[i] })).filter((d) => d.status === 'AVAILABLE'));
}));

// ---------------------------------------------------------------- rides
app.post('/rides', auth, wrap(async (req, res) => {
  const idem = req.get('idempotency-key');
  const key = idem && `idem:${req.user.user_id}:${idem}`;
  if (key) {
    const prev = await redis.get(key);
    if (prev) return res.status(200).set('Idempotent-Replay', 'true').json(JSON.parse(prev));
  }
  await trace(req.traceId, 'request.received', { rider_id: req.user.user_id });
  const ride = await rides.createRide(req.user.user_id, { ...req.body, pickup: asPoint(req.body?.pickup), drop: asPoint(req.body?.drop) }, req.traceId);
  if (key) await redis.set(key, JSON.stringify(ride), 'EX', 3600);
  return res.status(201).json(ride);
}));

app.get('/rides/:id', auth, wrap(async (req, res) => {
  const r = await rides.get(req.params.id);
  if (r.rider_id !== req.user.user_id && r.driver?.driver_id !== req.user.user_id) throw new ApiError(404, 'NOT_FOUND', 'ride not found');
  res.json(r);
}));
app.post('/rides/:id/cancel', auth, wrap(async (req, res) => res.json(await rides.riderCancel(req.user.user_id, req.params.id, req.traceId))));
for (const [action, to] of [['arrived', 'ARRIVED'], ['start', 'IN_PROGRESS'], ['complete', 'COMPLETED']]) {
  app.post(`/rides/:id/${action}`, auth, driverOnly, wrap(async (req, res) => res.json(await rides.driverTransition(req.user.user_id, req.params.id, to, req.traceId))));
}
app.post('/rides/:id/driver-cancel', auth, driverOnly, wrap(async (req, res) => res.json(await rides.driverCancel(req.user.user_id, req.params.id, req.traceId))));

// ---------------------------------------------------------------- ratings (double-blind)
app.post('/rides/:id/rating', auth, wrap(async (req, res) => {
  const stars = Number(req.body?.stars);
  if (!Number.isInteger(stars) || stars < 1 || stars > 5) throw new ApiError(400, 'BAD_STARS', 'stars must be 1-5');
  const out = await withTx(pool, async (c) => {
    const r = (await c.query('SELECT * FROM rides WHERE ride_id = $1', [req.params.id])).rows[0];
    if (!r || r.status !== 'COMPLETED') throw new ApiError(409, 'NOT_RATEABLE', 'only completed rides can be rated');
    const to = req.user.user_id === r.rider_id ? r.driver_id : req.user.user_id === r.driver_id ? r.rider_id : null;
    if (!to) throw new ApiError(404, 'NOT_FOUND', 'ride not found');
    const ins = await c.query('INSERT INTO ratings (ride_id, from_user, to_user, stars, comment) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING',
      [r.ride_id, req.user.user_id, to, stars, req.body?.comment ?? null]);
    if (!ins.rowCount) throw new ApiError(409, 'ALREADY_RATED', 'you already rated this ride');
    const u = (await c.query(
      `UPDATE users SET rating_avg = ROUND((rating_avg * rating_count + $2) / (rating_count + 1), 2), rating_count = rating_count + 1
        WHERE user_id = $1 RETURNING rating_avg, rating_count`, [to, stars])).rows[0];
    return { to, ...u };
  });
  await redis.hset(`driver:${out.to}`, 'rating', out.rating_avg).catch(() => {});
  res.status(201).json({ rated: out.to, new_average: out.rating_avg, ratings: out.rating_count });
}));
app.get('/rides/:id/ratings', auth, wrap(async (req, res) => {
  const all = (await pool.query('SELECT from_user, to_user, stars, comment, created_at FROM ratings WHERE ride_id = $1', [req.params.id])).rows;
  const mine = all.find((x) => x.from_user === req.user.user_id);
  // Blind: you see the rating you RECEIVED only after you gave yours (or 24 h later) - no retaliation.
  res.json(all.filter((x) => x.from_user === req.user.user_id || (x.to_user === req.user.user_id && (mine || Date.now() - new Date(x.created_at) > 86_400_000))));
}));

// ---------------------------------------------------------------- scheduling & history & payments
app.post('/rides/schedule', auth, wrap(async (req, res) => {
  const at = new Date(req.body?.pickup_at);
  if (Number.isNaN(at.getTime()) || at <= new Date()) throw new ApiError(400, 'BAD_TIME', 'pickup_at must be in the future');
  const id = `sch_${randomBytes(5).toString('hex')}`;
  const request = { pickup: asPoint(req.body.pickup), drop: asPoint(req.body.drop), vehicle_type: req.body.vehicle_type ?? 'MINI' };
  await pool.query('INSERT INTO scheduled_rides (schedule_id, rider_id, request, pickup_at) VALUES ($1, $2, $3, $4)', [id, req.user.user_id, request, at]);
  res.status(201).json({ schedule_id: id, pickup_at: at, dispatch_at: new Date(at.getTime() - config.scheduler.leadSeconds * 1000) });
}));
app.get('/schedules/:id', auth, wrap(async (req, res) => {
  const s = (await pool.query('SELECT * FROM scheduled_rides WHERE schedule_id = $1 AND rider_id = $2', [req.params.id, req.user.user_id])).rows[0];
  if (!s) throw new ApiError(404, 'NOT_FOUND', 'not found');
  res.json(s);
}));

app.get('/me/rides', auth, wrap(async (req, res) => {
  const col = req.user.role === 'DRIVER' ? 'driver_id' : 'rider_id';
  const live = (await pool.query(`SELECT ride_id, status, final_fare, created_at FROM rides WHERE ${col} = $1 AND NOT archived ORDER BY created_at DESC LIMIT 20`, [req.user.user_id])).rows;
  const table = req.user.role === 'DRIVER' ? 'trips_by_driver' : 'trips_by_rider';
  const archived = (await cass.execute(`SELECT ride_id, completed_at, trip FROM ${table} WHERE ${col} = ? LIMIT 20`, [req.user.user_id])).rows
    .map((r) => ({ ride_id: r.ride_id, completed_at: r.completed_at, ...JSON.parse(r.trip), source: 'cassandra' }));
  res.json({ live, archived, outstanding_balance: req.user.outstanding_balance });
}));

app.post('/me/settle', auth, wrap(async (req, res) => {
  if (!req.user.outstanding_balance) return res.json({ outstanding_balance: 0 });
  if (req.body?.payment_token) await pool.query('UPDATE users SET payment_token = $2 WHERE user_id = $1', [req.user.user_id, req.body.payment_token]);
  const failed = (await pool.query(`SELECT ride_id FROM rides WHERE rider_id = $1 AND payment_status = 'FAILED'`, [req.user.user_id])).rows;
  for (const r of failed) {
    await pool.query('INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)', [config.topics.trips, r.ride_id, { type: 'PAYMENT_RETRY', ride_id: r.ride_id, at: Date.now() }]);
  }
  return res.status(202).json({ retrying: failed.map((r) => r.ride_id) });
}));

// ---------------------------------------------------------------- data-centre failover
app.post('/recover/trip', auth, driverOnly, wrap(async (req, res) => {
  const s = openDigest(req.body?.digest, config.digestKey);
  if (!s || s.driver_id !== req.user.user_id) throw new ApiError(400, 'BAD_DIGEST', 'digest invalid, tampered or not yours');
  const restored = await withTx(pool, async (c) => {
    const exists = (await c.query('SELECT status FROM rides WHERE ride_id = $1', [s.ride_id])).rows[0];
    if (exists) return { restored: false, status: exists.status };
    await c.query(
      `INSERT INTO rides (ride_id, rider_id, driver_id, status, vehicle_type, pickup_lat, pickup_lon, drop_lat, drop_lon, pickup_cell,
                          quoted_fare, surge, est_distance_m, est_duration_s, final_fare, accepted_at, started_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, now(), CASE WHEN $4 = 'IN_PROGRESS' THEN now() END)`,
      [s.ride_id, s.rider_id, s.driver_id, s.status, s.vehicle_type, s.pickup[0], s.pickup[1], s.drop[0], s.drop[1], s.pickup_cell,
        s.quoted_fare, s.surge, s.est_distance_m, s.est_duration_s, s.final_fare]);
    await c.query(`UPDATE drivers SET status = 'ON_TRIP' WHERE driver_id = $1`, [s.driver_id]);
    return { restored: true, status: s.status };
  });
  res.json({ ride_id: s.ride_id, ...restored, digest_age_s: Math.round((Date.now() - s.sealed_at) / 1000) });
}));

app.get('/traces/:id', wrap(async (req, res) => {
  const spans = (await redis.lrange(`trace:${req.params.id}`, 0, -1)).map((x) => JSON.parse(x));
  const t0 = spans[0]?.at ?? 0;
  res.json(spans.map((s) => ({ ...s, t_ms: s.at - t0 })));
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ code: 'BAD_JSON' });
  const status = err.status ?? 500;
  if (status >= 500) console.error('[api]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message, ...err.extra });
});
app.listen(config.port, () => console.log(`[api] :${config.port}`));
