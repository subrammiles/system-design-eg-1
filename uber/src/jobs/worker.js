// Background jobs.
//
//   outbox relay      PostgreSQL outbox -> Kafka (single leader via advisory lock: events keep commit order)
//   location history  driver-locations -> Cassandra (batched writes: the "cold path", kept 90 days;
//                     points recorded during a trip also go to trip_points for billing/audit)
//   trip archiver     completed + paid trips move from PostgreSQL ("live Trip DB") to Cassandra
//                     (trips_by_rider / trips_by_driver), keeping the relational DB small
//   scheduler         scheduled rides are dispatched LEAD seconds before pickup time
//   stale drivers     AVAILABLE drivers with no ping for 2 min -> OFFLINE (removed from matching)
import { config } from '../shared/config.js';
import { createCassandra, createPg, createProducer, createRedis, kafka, loadGraph, retry, sleep, tracer, withTx } from '../shared/clients.js';
import { pushToUser } from '../shared/push.js';
import { RideService } from '../shared/rides.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const redis = createRedis();
const cass = createCassandra();
await retry('cassandra', () => cass.connect());
const producer = await createProducer();
const trace = tracer(redis, 'jobs');
const rides = new RideService({ pool, redis, graph: await loadGraph(pool), trace });
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const every = (ms, fn) => (async () => { for (;;) { try { await fn(); } catch (e) { console.error('[jobs]', e.message); } await sleep(ms); } })();

// ---------------------------------------------------------------- outbox relay (leader)
(async () => {
  const session = await pool.connect();
  while (!(await session.query('SELECT pg_try_advisory_lock(5150) AS ok')).rows[0].ok) await sleep(2000);
  log('[outbox] leader');
  for (;;) {
    try {
      const n = await withTx(pool, async (c) => {
        const { rows } = await c.query('SELECT * FROM outbox ORDER BY id LIMIT 200 FOR UPDATE SKIP LOCKED');
        if (!rows.length) return 0;
        for (const r of rows) await producer.send(r.topic, r.key, r.payload, r.trace_id);
        await c.query('DELETE FROM outbox WHERE id = ANY($1)', [rows.map((r) => r.id)]);
        return rows.length;
      });
      if (!n) await sleep(100);
    } catch (e) {
      console.error('[outbox]', e.message);
      await sleep(1000);
    }
  }
})();

// ---------------------------------------------------------------- location history -> Cassandra (batched)
(async () => {
  const consumer = kafka.consumer({ groupId: 'location-history' });
  await retry('kafka', () => consumer.connect());
  await consumer.subscribe({ topic: config.topics.driverLocations });
  let written = 0;
  setInterval(() => { if (written) log(`[history] ${written} GPS points written to Cassandra`); written = 0; }, 30_000).unref();
  await consumer.run({
    eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
      const queries = [];
      for (const m of batch.messages) {
        const p = JSON.parse(m.value.toString());
        const ts = new Date(p.ts);
        queries.push({ query: 'INSERT INTO location_history (driver_id, day, ts, lat, lon, ride_id) VALUES (?, ?, ?, ?, ?, ?)',
          params: [p.driver_id, ts.toISOString().slice(0, 10), ts, p.lat, p.lon, p.ride_id] });
        if (p.ride_id && p.phase === 'IN_PROGRESS') queries.push({ query: 'INSERT INTO trip_points (ride_id, ts, lat, lon) VALUES (?, ?, ?, ?)', params: [p.ride_id, ts, p.lat, p.lon] });
      }
      for (let i = 0; i < queries.length; i += 50) await Promise.all(queries.slice(i, i + 50).map((q) => cass.execute(q.query, q.params)));
      written += batch.messages.length;
      for (const m of batch.messages) resolveOffset(m.offset);
      await heartbeat();
    },
  });
})();

// ---------------------------------------------------------------- trip archiver: PostgreSQL -> Cassandra
every(5000, async () => {
  const { rows } = await pool.query(
    `SELECT r.*, d.name AS driver_name, u.name AS rider_name FROM rides r JOIN users d ON d.user_id = r.driver_id JOIN users u ON u.user_id = r.rider_id
      WHERE r.status = 'COMPLETED' AND r.payment_status = 'PAID' AND NOT r.archived ORDER BY r.completed_at LIMIT 100`);
  for (const r of rows) {
    const trip = JSON.stringify({ status: r.status, fare: r.final_fare, fare_basis: r.fare_basis, distance_m: r.actual_distance_m,
      pickup: [r.pickup_lat, r.pickup_lon], drop: [r.drop_lat, r.drop_lon], driver: r.driver_name, rider: r.rider_name, vehicle_type: r.vehicle_type });
    await cass.execute('INSERT INTO trips_by_rider (rider_id, completed_at, ride_id, trip) VALUES (?, ?, ?, ?)', [r.rider_id, r.completed_at, r.ride_id, trip]);
    await cass.execute('INSERT INTO trips_by_driver (driver_id, completed_at, ride_id, trip) VALUES (?, ?, ?, ?)', [r.driver_id, r.completed_at, r.ride_id, trip]);
    // Keep a slim row (ratings / payments reference it); the full history lives in Cassandra now.
    await pool.query('UPDATE rides SET archived = true WHERE ride_id = $1', [r.ride_id]);
  }
  if (rows.length) log(`[archiver] moved ${rows.length} completed trips to Cassandra`);
});

// ---------------------------------------------------------------- scheduled rides
every(2000, async () => {
  const { rows } = await pool.query(
    `UPDATE scheduled_rides SET status = 'DISPATCHED' WHERE schedule_id IN (
       SELECT schedule_id FROM scheduled_rides WHERE status = 'SCHEDULED' AND pickup_at - ($1 || ' seconds')::interval <= now()
        LIMIT 20 FOR UPDATE SKIP LOCKED) RETURNING *`, [String(config.scheduler.leadSeconds)]);
  for (const s of rows) {
    try {
      const ride = await rides.createRide(s.rider_id, { ...s.request, scheduled_for: s.pickup_at }, `sched-${s.schedule_id}`);
      await pool.query('UPDATE scheduled_rides SET ride_id = $2 WHERE schedule_id = $1', [s.schedule_id, ride.ride_id]);
      await pushToUser(redis, s.rider_id, { type: 'scheduled_ride_dispatching', schedule_id: s.schedule_id, ride_id: ride.ride_id });
      log(`[scheduler] ${s.schedule_id} -> ride ${ride.ride_id} (pickup at ${s.pickup_at.toISOString()})`);
    } catch (e) {
      await pool.query(`UPDATE scheduled_rides SET status = 'CANCELLED' WHERE schedule_id = $1`, [s.schedule_id]);
      await pushToUser(redis, s.rider_id, { type: 'scheduled_ride_failed', schedule_id: s.schedule_id, reason: e.message });
    }
  }
});

// ---------------------------------------------------------------- stale drivers
every(15_000, async () => {
  const { rows } = await pool.query(`SELECT driver_id FROM drivers WHERE status = 'AVAILABLE'`);
  for (const { driver_id: id } of rows) {
    const ts = Number((await redis.hget(`driver:${id}`, 'ts')) ?? 0);
    if (Date.now() - ts > 120_000) {
      const r = await pool.query(`UPDATE drivers SET status = 'OFFLINE' WHERE driver_id = $1 AND status = 'AVAILABLE'`, [id]);
      if (r.rowCount) {
        await redis.multi().hset(`driver:${id}`, 'status', 'OFFLINE').zrem(`geo:${config.region}`, id).exec();
        log(`[stale] ${id} went silent -> OFFLINE`);
      }
    }
  }
});
log('[jobs] outbox, history, archiver, scheduler, stale-driver loops running');
