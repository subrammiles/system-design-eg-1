// Trip service core: create rides and move them through the state machine.
// Used by the API (rider/driver actions) and the scheduler (scheduled rides).
//
// Strong consistency where it matters: every transition is
//   UPDATE rides SET status = <to> ... WHERE ride_id = $1 AND status = <from>
// plus partial unique indexes (one active ride per driver, one open ride per rider).
// Every transition writes an outbox event in the same transaction (Kafka gets it exactly when
// the state really changed), and the driver gets a fresh encrypted state digest.
import { randomBytes } from 'node:crypto';
import { config } from './config.js';
import { geohashEncode, haversine } from './geo.js';
import { pushToUser } from './push.js';
import { canTransition, fare, finalFare, sealDigest, signQuote, verifyQuote } from './rules.js';
import { withTx } from './clients.js';

export class ApiError extends Error {
  constructor(status, code, message, extra = {}) {
    super(message);
    Object.assign(this, { status, code, extra });
  }
}

export const PICKUP_CELL_PRECISION = 5; // ~4.9 km cells = dispatch shard key (Kafka partition key)
export const SURGE_CELL_PRECISION = 6;  // ~1.2 x 0.6 km cells = surge heatmap

export class RideService {
  constructor({ pool, redis, graph, trace }) {
    Object.assign(this, { pool, redis, graph, trace });
  }

  /** Road-network distance and time between two points (not straight line). */
  routeBetween(a, b) {
    const s = this.graph.nearestNode(a.lat, a.lon);
    const d = this.graph.nearestNode(b.lat, b.lon);
    if (!s || !d) throw new ApiError(400, 'OUT_OF_AREA', 'location outside the service area');
    if (s.index === d.index) return { distanceM: Math.round(haversine(a.lat, a.lon, b.lat, b.lon)), durationS: 60 };
    const r = this.graph.route(s.index, d.index, { mode: 'fastest' });
    const distanceM = r.edges.reduce((sum, ei) => sum + this.graph.edges[ei].length_m, 0);
    return { distanceM, durationS: Math.round(r.cost) };
  }

  async surgeAt(lat, lon) {
    const v = await this.redis.hget(`surge:${config.region}`, geohashEncode(lat, lon, SURGE_CELL_PRECISION));
    return v ? Number(v) : 1;
  }

  async estimate(pickup, drop, vehicleType = 'MINI') {
    if (!config.pricing.vehicleMultiplier[vehicleType]) throw new ApiError(400, 'BAD_VEHICLE', 'vehicle_type must be MINI, SEDAN or XL');
    const { distanceM, durationS } = this.routeBetween(pickup, drop);
    const surge = await this.surgeAt(pickup.lat, pickup.lon);
    const f = fare({ distanceM, durationS, vehicleType, surge, pricing: config.pricing });
    const exp = Date.now() + config.pricing.quoteTtlSeconds * 1000;
    const quote = { pickup, drop, vehicle_type: vehicleType, fare: f.total, surge, distance_m: distanceM, duration_s: durationS, exp };
    return { fare: f.total, breakdown: f.breakdown, surge, distance_m: distanceM, duration_s: durationS, currency: 'INR',
      quote_token: signQuote(quote, config.authSecret), valid_until: new Date(exp).toISOString() };
  }

  /** Create a ride (DISPATCHING) and hand it to the dispatcher that owns its pickup cell. */
  async createRide(riderId, { pickup, drop, vehicle_type: vehicleType = 'MINI', quote_token: quoteToken, scheduled_for: scheduledFor }, traceId) {
    const rider = (await this.pool.query('SELECT * FROM users WHERE user_id = $1', [riderId])).rows[0];
    if (!rider || rider.role !== 'RIDER') throw new ApiError(403, 'NOT_A_RIDER', 'only riders can request rides');
    if (rider.outstanding_balance > 0) {
      throw new ApiError(402, 'OUTSTANDING_BALANCE', `settle the unpaid ₹${rider.outstanding_balance / 100} before requesting a new ride`);
    }
    // Upfront price: honour a valid quote for the same trip, else price it now.
    let q = verifyQuote(quoteToken, config.authSecret);
    if (!q || q.vehicle_type !== vehicleType || haversine(q.pickup.lat, q.pickup.lon, pickup.lat, pickup.lon) > 100) {
      q = await this.estimate(pickup, drop, vehicleType);
    }
    const rideId = `ride_${randomBytes(6).toString('hex')}`;
    const cell = geohashEncode(pickup.lat, pickup.lon, PICKUP_CELL_PRECISION);
    try {
      await withTx(this.pool, async (c) => {
        await c.query(
          `INSERT INTO rides (ride_id, rider_id, status, vehicle_type, pickup_lat, pickup_lon, drop_lat, drop_lon, pickup_cell,
                              quoted_fare, surge, est_distance_m, est_duration_s, trace_id, scheduled_for)
           VALUES ($1, $2, 'DISPATCHING', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
          [rideId, riderId, vehicleType, pickup.lat, pickup.lon, drop.lat, drop.lon, cell, q.fare, q.surge, q.distance_m, q.duration_s, traceId ?? null, scheduledFor ?? null]);
        await this.outbox(c, config.topics.dispatch, cell, { type: 'RIDE_REQUESTED', ride_id: rideId, pickup, cell: geohashEncode(pickup.lat, pickup.lon, SURGE_CELL_PRECISION) }, traceId);
      });
    } catch (err) {
      if (err.code === '23505') throw new ApiError(409, 'RIDE_IN_PROGRESS', 'you already have an open ride');
      throw err;
    }
    await this.redis.set(`ride:${rideId}:cell`, cell, 'EX', 86400);
    await this.trace(traceId, 'ride.created', { ride_id: rideId, fare: q.fare, surge: q.surge, cell });
    return this.get(rideId);
  }

  async outbox(c, topic, key, payload, traceId) {
    await c.query('INSERT INTO outbox (topic, key, payload, trace_id) VALUES ($1, $2, $3, $4)', [topic, key, { ...payload, at: Date.now() }, traceId ?? null]);
  }

  async get(rideId) {
    const r = (await this.pool.query(
      `SELECT r.*, u.name AS driver_name, u.rating_avg AS driver_rating, d.plate, d.vehicle_type AS driver_vehicle
         FROM rides r LEFT JOIN users u ON u.user_id = r.driver_id LEFT JOIN drivers d ON d.driver_id = r.driver_id WHERE r.ride_id = $1`, [rideId])).rows[0];
    if (!r) throw new ApiError(404, 'NOT_FOUND', 'ride not found');
    return {
      ride_id: r.ride_id, status: r.status, rider_id: r.rider_id, vehicle_type: r.vehicle_type,
      pickup: { lat: r.pickup_lat, lon: r.pickup_lon }, drop: { lat: r.drop_lat, lon: r.drop_lon },
      quoted_fare: r.quoted_fare, surge: r.surge, est_distance_m: r.est_distance_m, est_duration_s: r.est_duration_s,
      driver: r.driver_id ? { driver_id: r.driver_id, name: r.driver_name, rating: r.driver_rating, plate: r.plate, vehicle_type: r.driver_vehicle } : null,
      pickup_eta_s: r.pickup_eta_s, final_fare: r.final_fare, fare_basis: r.fare_basis, actual_distance_m: r.actual_distance_m,
      payment_status: r.payment_status, cancel_reason: r.cancel_reason, dispatch_round: r.dispatch_round, trace_id: r.trace_id,
      created_at: r.created_at, accepted_at: r.accepted_at, completed_at: r.completed_at,
    };
  }

  /** Driver-side transitions: ARRIVED, IN_PROGRESS (start), COMPLETED. */
  async driverTransition(driverId, rideId, to, traceId) {
    const from = { ARRIVED: 'ACCEPTED', IN_PROGRESS: 'ARRIVED', COMPLETED: 'IN_PROGRESS' }[to];
    if (!from || !canTransition(from, to)) throw new ApiError(400, 'BAD_TRANSITION', `cannot move to ${to}`);
    const stamp = { ARRIVED: 'arrived_at', IN_PROGRESS: 'started_at', COMPLETED: 'completed_at' }[to];
    const out = await withTx(this.pool, async (c) => {
      const r = (await c.query('SELECT * FROM rides WHERE ride_id = $1 AND driver_id = $2 FOR UPDATE', [rideId, driverId])).rows[0];
      if (!r) throw new ApiError(404, 'NOT_FOUND', 'not your ride');
      if (r.status === to) return { r, already: true };
      if (r.status !== from) throw new ApiError(409, 'BAD_STATE', `ride is ${r.status}, expected ${from}`);
      const extra = {};
      if (to === 'COMPLETED') {
        // Distance actually driven, accumulated from the GPS trace during the trip (location service).
        const traced = Number((await this.redis.get(`ride:${rideId}:dist`)) ?? 0);
        const actual = Math.round(traced || r.est_distance_m);
        const duration = Math.round((Date.now() - new Date(r.started_at).getTime()) / 1000);
        const f = finalFare({ quoted: r.quoted_fare, estimatedDistanceM: r.est_distance_m, actualDistanceM: actual,
          actualDurationS: Math.max(duration, 60), vehicleType: r.vehicle_type, surge: r.surge, pricing: config.pricing });
        Object.assign(extra, { final_fare: f.total, fare_basis: f.basis, actual_distance_m: actual, payment_status: 'PENDING' });
        await c.query(`UPDATE drivers SET status = 'AVAILABLE', last_trip_ended = now(), version = version + 1 WHERE driver_id = $1`, [driverId]);
      }
      const sets = Object.keys(extra).map((k, i) => `${k} = $${i + 3}`).join(', ');
      const row = (await c.query(
        `UPDATE rides SET status = '${to}', ${stamp} = now(), updated_at = now(), version = version + 1${sets ? `, ${sets}` : ''}
          WHERE ride_id = $1 AND status = $2 RETURNING *`, [rideId, from, ...Object.values(extra)])).rows[0];
      if (!row) throw new ApiError(409, 'CONFLICT', 'ride changed concurrently');
      await this.outbox(c, config.topics.trips, rideId, {
        type: { ARRIVED: 'DRIVER_ARRIVED', IN_PROGRESS: 'TRIP_STARTED', COMPLETED: 'TRIP_COMPLETED' }[to],
        ride_id: rideId, rider_id: row.rider_id, driver_id: driverId, final_fare: row.final_fare, actual_distance_m: row.actual_distance_m,
      }, row.trace_id ?? traceId); // one ride = one trace, whichever request moved it
      return { r: row };
    });
    const r = out.r;
    await this.redis.hset(`driver:${driverId}`, to === 'COMPLETED' ? { status: 'AVAILABLE', ride_id: '', phase: '' } : { phase: to });
    const msg = {
      ARRIVED: { type: 'driver_arrived', ride_id: rideId, text: 'Your driver has arrived' },
      IN_PROGRESS: { type: 'trip_started', ride_id: rideId, text: 'Trip started' },
      COMPLETED: { type: 'trip_completed', ride_id: rideId, fare: r.final_fare, basis: r.fare_basis, distance_m: r.actual_distance_m },
    }[to];
    await pushToUser(this.redis, r.rider_id, msg);
    await this.sendDigest(r);
    await this.trace(r.trace_id, `ride.${to.toLowerCase()}`, { ride_id: rideId });
    return this.get(rideId);
  }

  /** Rider cancels (free before acceptance; fee if the driver has been on the way for 2+ minutes). */
  async riderCancel(riderId, rideId, traceId) {
    const out = await withTx(this.pool, async (c) => {
      const r = (await c.query('SELECT * FROM rides WHERE ride_id = $1 AND rider_id = $2 FOR UPDATE', [rideId, riderId])).rows[0];
      if (!r) throw new ApiError(404, 'NOT_FOUND', 'ride not found');
      if (!canTransition(r.status, 'CANCELLED')) throw new ApiError(409, 'NOT_CANCELLABLE', `ride is ${r.status}`);
      const fee = r.accepted_at && Date.now() - new Date(r.accepted_at).getTime() > 120_000 ? 5000 : 0;
      await c.query(`UPDATE rides SET status = 'CANCELLED', cancel_reason = 'rider', final_fare = $2::bigint, updated_at = now(), version = version + 1,
                     payment_status = CASE WHEN $2::bigint > 0 THEN 'PENDING' ELSE payment_status END WHERE ride_id = $1`, [rideId, fee]);
      if (r.driver_id) await c.query(`UPDATE drivers SET status = 'AVAILABLE' WHERE driver_id = $1 AND status = 'ON_TRIP'`, [r.driver_id]);
      await this.outbox(c, config.topics.dispatch, r.pickup_cell, { type: 'RIDE_CANCELLED', ride_id: rideId }, r.trace_id ?? traceId);
      await this.outbox(c, config.topics.trips, rideId, { type: 'RIDE_CANCELLED', ride_id: rideId, rider_id: riderId, driver_id: r.driver_id, cancellation_fee: fee }, r.trace_id ?? traceId);
      return { r, fee };
    });
    if (out.r.driver_id) {
      await this.redis.hset(`driver:${out.r.driver_id}`, { status: 'AVAILABLE', ride_id: '', phase: '' });
      await pushToUser(this.redis, out.r.driver_id, { type: 'ride_cancelled', ride_id: rideId, by: 'rider' });
    }
    return { ...(await this.get(rideId)), cancellation_fee: out.fee };
  }

  /** Driver cancels after accepting: the ride goes back to dispatch (re-matching), driver penalised. */
  async driverCancel(driverId, rideId, traceId) {
    const r = await withTx(this.pool, async (c) => {
      const row = (await c.query(
        `UPDATE rides SET status = 'DISPATCHING', driver_id = NULL, pickup_eta_s = NULL, accepted_at = NULL, updated_at = now(), version = version + 1
          WHERE ride_id = $1 AND driver_id = $2 AND status IN ('ACCEPTED', 'ARRIVED') RETURNING *`, [rideId, driverId])).rows[0];
      if (!row) throw new ApiError(409, 'NOT_CANCELLABLE', 'only an accepted, not yet started ride can be cancelled by the driver');
      await c.query(`UPDATE drivers SET status = 'AVAILABLE', offers_accepted = GREATEST(offers_accepted - 1, 0) WHERE driver_id = $1`, [driverId]);
      await c.query(`UPDATE ride_offers SET status = 'REJECTED' WHERE ride_id = $1 AND driver_id = $2`, [rideId, driverId]);
      await this.outbox(c, config.topics.dispatch, row.pickup_cell, { type: 'RIDE_REQUESTED', ride_id: rideId, rematch: true }, row.trace_id ?? traceId);
      return row;
    });
    await this.redis.hset(`driver:${driverId}`, { status: 'AVAILABLE', ride_id: '', phase: '' });
    await pushToUser(this.redis, r.rider_id, { type: 'rematching', ride_id: rideId, text: 'Your driver cancelled - finding you another driver' });
    await this.trace(r.trace_id, 'ride.driver_cancelled', { ride_id: rideId, driver_id: driverId });
    return this.get(rideId);
  }

  /** After each transition the driver's phone gets an encrypted snapshot (data-centre failover). */
  async sendDigest(r) {
    if (!r.driver_id) return;
    const digest = sealDigest({
      ride_id: r.ride_id, rider_id: r.rider_id, driver_id: r.driver_id, status: r.status, vehicle_type: r.vehicle_type,
      pickup: [r.pickup_lat, r.pickup_lon], drop: [r.drop_lat, r.drop_lon], pickup_cell: r.pickup_cell, quoted_fare: r.quoted_fare,
      surge: Number(r.surge), est_distance_m: r.est_distance_m, est_duration_s: r.est_duration_s, final_fare: r.final_fare,
    }, config.digestKey);
    await pushToUser(this.redis, r.driver_id, { type: 'state_digest', ride_id: r.ride_id, digest });
  }
}
