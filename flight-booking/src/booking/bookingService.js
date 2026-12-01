// Booking service: the strongly consistent write path.
//
// RESERVE (hold)   1. Redis: lock ALL requested seats atomically (SET NX PX, Lua)      fast, cross-server
//                  2. DB:    UPDATE seats ... WHERE status='AVAILABLE' AND version=<read>  optimistic, final arbiter
//                            UPDATE cabin_inventory ... WHERE held+sold+n <= sell_limit  (CHECK constraint too)
//                            INSERT booking (HELD, expires in 10 min, price locked)
//                  -> one seat, many buyers: exactly one wins; everyone else gets 409 immediately
//
// PAY -> CONFIRM   a saga (orchestrated here), each step persisted, each with a compensation:
//                  booking PAYMENT_PENDING -> gateway charge (idempotency key per attempt)
//                    success  -> confirm: seats HELD->BOOKED, PNR      fails? -> REFUND + release seats
//                    declined -> back to HELD (retry with another card while the hold lasts)
//                    unknown  -> stay PAYMENT_PENDING; the reconciler asks the gateway later
//
// Any money/seat change is audited (booking_events) and published via the outbox.
import { randomBytes, randomUUID } from 'node:crypto';
import { ApiError, withTx } from '../shared/clients.js';
import { dynamicPrice, newPnr, refundFor, signQuote, verifyQuote } from '../domain/rules.js';
import { bitIsSet } from '../shared/inventoryCache.js';

const newBookingId = () => `bk_${randomBytes(6).toString('hex')}`;

export class BookingService {
  constructor({ pool, redis, inventory, gateway, config }) {
    Object.assign(this, { pool, redis, inventory, gateway, config });
  }

  // ================================================================ helpers

  async event(c, bookingId, event, detail = {}) {
    await c.query('INSERT INTO booking_events (booking_id, event, detail) VALUES ($1, $2, $3)', [bookingId, event, detail]);
  }

  async publish(c, type, payload) {
    await c.query('INSERT INTO outbox (payload) VALUES ($1)', [{ event_id: randomUUID(), type, at: Date.now(), ...payload }]);
  }

  async flight(c, flightId) {
    const f = (await c.query('SELECT * FROM flights WHERE flight_id = $1', [flightId])).rows[0];
    if (!f) throw new ApiError(404, 'NO_FLIGHT', 'flight not found');
    return f;
  }

  priceFor(flight, inv) {
    return dynamicPrice({ baseFare: flight.base_fares[inv.cabin], sold: inv.sold, held: inv.held, capacity: inv.capacity, departsAt: flight.departs_at });
  }

  // ================================================================ read side for a chosen flight

  /** "L2 price refresh": live price from physical inventory + a signed quote honoured for 10 min. */
  async quote(flightId, cabin, pax) {
    const f = await this.flight(this.pool, flightId);
    const inv = (await this.pool.query('SELECT * FROM cabin_inventory WHERE flight_id = $1 AND cabin = $2', [flightId, cabin])).rows[0];
    if (!inv) throw new ApiError(400, 'NO_CABIN', `no ${cabin} cabin on this flight`);
    const { price, factors } = this.priceFor(f, inv);
    const exp = Date.now() + this.config.quote.ttlSeconds * 1000;
    return {
      flight_id: Number(flightId), cabin, pax, price_per_pax: price, total: price * pax, currency: 'INR', factors,
      seats_left: inv.sell_limit - inv.held - inv.sold, valid_until: new Date(exp).toISOString(),
      quote_token: signQuote({ flight_id: Number(flightId), cabin, pax, price, exp }, this.config.authSecret),
    };
  }

  /** Seat map from the Redis bitmap (O(1) per seat), layout from the DB. */
  async seatMap(flightId) {
    const f = await this.flight(this.pool, flightId);
    await this.inventory.ensureSeatMap(this.pool, flightId);
    const bits = await this.inventory.seatMapBits(flightId);
    const { rows } = await this.pool.query('SELECT seat_no, ordinal, cabin, position FROM seats WHERE flight_id = $1 ORDER BY ordinal', [flightId]);
    return {
      flight_id: f.flight_id, flight_no: f.flight_no, aircraft: f.aircraft,
      seats: rows.map((s) => ({ ...s, available: !bitIsSet(bits, s.ordinal) })),
    };
  }

  // ================================================================ idempotency

  /**
   * Claim (user, key) before doing work; a retry gets the stored response. A claim older than
   * 60 s with no response (crashed mid-request) may be taken over.
   */
  async idempotent(userId, key, body, fn) {
    if (!key) return fn();
    const hash = JSON.stringify(body ?? {});
    const claimed = await this.pool.query(
      `INSERT INTO idempotency_keys (user_id, key, request_hash) VALUES ($1, $2, $3)
       ON CONFLICT (user_id, key) DO UPDATE SET created_at = now()
         WHERE idempotency_keys.status_code = 0 AND idempotency_keys.created_at < now() - interval '60 seconds'
       RETURNING key`, [userId, key, hash]);
    if (!claimed.rowCount) {
      const row = (await this.pool.query('SELECT * FROM idempotency_keys WHERE user_id = $1 AND key = $2', [userId, key])).rows[0];
      if (row.request_hash !== hash) throw new ApiError(422, 'IDEMPOTENCY_KEY_REUSED', 'Idempotency-Key used with a different request');
      if (row.status_code === 0) throw new ApiError(409, 'IN_PROGRESS', 'the original request is still being processed');
      return { status: row.status_code, body: row.response, replayed: true };
    }
    try {
      const out = await fn();
      await this.pool.query('UPDATE idempotency_keys SET status_code = $3, response = $4 WHERE user_id = $1 AND key = $2', [userId, key, out.status, out.body]);
      return out;
    } catch (err) {
      if (err instanceof ApiError && err.status < 500) {
        // Deterministic outcome: remember it too (a retry gets the same answer).
        await this.pool.query('UPDATE idempotency_keys SET status_code = $3, response = $4 WHERE user_id = $1 AND key = $2',
          [userId, key, err.status, { code: err.code, error: err.message, ...err.extra }]);
      } else {
        await this.pool.query('DELETE FROM idempotency_keys WHERE user_id = $1 AND key = $2', [userId, key]);
      }
      throw err;
    }
  }

  // ================================================================ 1. RESERVE

  async rateLimit(userId) {
    const k = `rl:hold:${userId}:${Math.floor(Date.now() / 60_000)}`;
    const n = (await this.redis.multi().incr(k).expire(k, 120).exec())[0][1];
    if (n > this.config.rateLimit.holdsPerMinute) throw new ApiError(429, 'RATE_LIMITED', 'too many reservation attempts');
  }

  /** Flash-sale waiting room: only admitted tickets (FIFO, drained at a fixed rate) may reserve. */
  async checkAdmission(flight, userId, ticket) {
    if (!flight.high_demand) return;
    const t = Number(ticket);
    if (!Number.isInteger(t)) throw new ApiError(428, 'QUEUE_REQUIRED', 'high-demand flight: join the waiting room first (POST /flights/:id/queue)');
    const [owner, head] = await this.redis.mget(`queue:${flight.flight_id}:owner:${t}`, `queue:${flight.flight_id}:head`);
    if (owner !== userId) throw new ApiError(403, 'NOT_YOUR_TICKET', 'queue ticket belongs to someone else');
    if (t > Number(head ?? 0)) throw new ApiError(425, 'NOT_YET_ADMITTED', 'still waiting in the queue', { ticket: t, admitted_up_to: Number(head ?? 0) });
  }

  async hold(user, input, idemKey, queueTicket) {
    return this.idempotent(user.user_id, idemKey, input, async () => {
      await this.rateLimit(user.user_id);
      const flightId = Number(input?.flight_id);
      const cabin = input?.cabin ?? 'ECONOMY';
      const passengers = input?.passengers ?? [];
      const seats = input?.seats ?? null;
      const pax = passengers.length;
      if (!pax || pax > this.config.hold.maxSeatsPerBooking || passengers.some((p) => !p?.name)) {
        throw new ApiError(400, 'BAD_PASSENGERS', `1-${this.config.hold.maxSeatsPerBooking} passengers with names required`);
      }
      if (seats && (seats.length !== pax || new Set(seats).size !== pax)) throw new ApiError(400, 'BAD_SEATS', 'choose one distinct seat per passenger');

      const f = await this.flight(this.pool, flightId);
      if (f.status !== 'SCHEDULED' || new Date(f.departs_at) <= new Date()) throw new ApiError(409, 'NOT_BOOKABLE', 'flight is not open for booking');
      await this.checkAdmission(f, user.user_id, queueTicket);

      const ttl = this.config.hold.allowCustomTtl && input.hold_ttl_seconds ? Number(input.hold_ttl_seconds) : this.config.hold.ttlSeconds;
      const bookingId = newBookingId();
      const lockMs = (ttl + this.config.hold.paymentGraceSeconds) * 1000;

      // Step 1: distributed lock on every seat (fast rejection, no DB load for losers).
      if (seats) {
        const taken = await this.inventory.lockSeats(flightId, seats, bookingId, lockMs);
        if (taken) throw new ApiError(409, 'SEAT_UNAVAILABLE', `seat ${taken} was just taken by someone else`, { seat: taken });
      }

      try {
        const out = await withTx(this.pool, async (c) => {
          let seatRows = [];
          if (seats) {
            // Step 2: optimistic update against the versions we read. Redis could have lost a lock
            // (failover) - this is the safety net that makes double booking impossible.
            seatRows = (await c.query('SELECT seat_no, ordinal, cabin, status, version FROM seats WHERE flight_id = $1 AND seat_no = ANY($2)', [flightId, seats])).rows;
            if (seatRows.length !== pax) throw new ApiError(400, 'NO_SUCH_SEAT', 'unknown seat number');
            if (seatRows.some((s) => s.cabin !== cabin)) throw new ApiError(400, 'WRONG_CABIN', `all seats must be in ${cabin}`);
            const busy = seatRows.find((s) => s.status !== 'AVAILABLE');
            if (busy) throw new ApiError(409, 'SEAT_UNAVAILABLE', `seat ${busy.seat_no} is not available`, { seat: busy.seat_no });
            const upd = await c.query(
              `UPDATE seats s SET status = 'HELD', booking_id = $2, version = s.version + 1
                 FROM unnest($3::text[], $4::int[]) AS v(seat_no, version)
                WHERE s.flight_id = $1 AND s.seat_no = v.seat_no AND s.version = v.version AND s.status = 'AVAILABLE'`,
              [flightId, bookingId, seatRows.map((s) => s.seat_no), seatRows.map((s) => s.version)]);
            if (upd.rowCount !== pax) throw new ApiError(409, 'SEAT_UNAVAILABLE', 'seat was modified concurrently (version changed)');
          }

          // Cabin counter: never more than the sell limit (capacity + overbooking for unassigned seats).
          const inv = (await c.query(
            `UPDATE cabin_inventory SET held = held + $3
              WHERE flight_id = $1 AND cabin = $2 AND held + sold + $3 <= sell_limit RETURNING *`, [flightId, cabin, pax])).rows[0];
          if (!inv) throw new ApiError(409, 'SOLD_OUT', `${cabin} is sold out`);

          // Price: honour a valid quote, otherwise the live price (computed before this hold).
          const q = verifyQuote(input.quote_token, this.config.authSecret);
          const live = this.priceFor(f, { ...inv, held: inv.held - pax }).price;
          const price = q && q.flight_id === flightId && q.cabin === cabin && q.pax === pax ? q.price : live;

          const b = (await c.query(
            `INSERT INTO bookings (booking_id, user_id, flight_id, cabin, seat_numbers, passengers, pax_count, price_per_pax, total_amount, status, hold_expires_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'HELD', now() + ($10 || ' seconds')::interval) RETURNING *`,
            [bookingId, user.user_id, flightId, cabin, seats, JSON.stringify(passengers), pax, price, price * pax, String(ttl)])).rows[0];
          await this.event(c, bookingId, 'HELD', { seats, price_per_pax: price, quoted: Boolean(q), ttl });
          await this.publish(c, 'SEATS_HELD', { booking_id: bookingId, flight_id: flightId, cabin, pax });
          return { booking: b, ordinals: seatRows.map((s) => s.ordinal), pricedFromQuote: Boolean(q), live };
        });

        await this.inventory.setSeatBits(flightId, out.ordinals, true);
        await this.inventory.adjustAvailability(flightId, cabin, -pax);
        return { status: 201, body: { ...this.view(out.booking), price_locked_from_quote: out.pricedFromQuote } };
      } catch (err) {
        if (seats) await this.inventory.unlockSeats(flightId, seats, bookingId);
        throw err;
      }
    });
  }

  // ================================================================ 2. PAY -> 3. CONFIRM (saga)

  async pay(user, bookingId, input, idemKey) {
    return this.idempotent(user.user_id, idemKey, { bookingId, ...input }, async () => {
      const source = input?.payment_token;
      if (!source) throw new ApiError(400, 'NO_PAYMENT', 'payment_token required');

      // Saga step A: mark PAYMENT_PENDING and record the payment attempt BEFORE calling out.
      const attempt = await withTx(this.pool, async (c) => {
        const b = (await c.query('SELECT * FROM bookings WHERE booking_id = $1 AND user_id = $2 FOR UPDATE', [bookingId, user.user_id])).rows[0];
        if (!b) throw new ApiError(404, 'NOT_FOUND', 'booking not found');
        if (b.status === 'CONFIRMED') throw new ApiError(409, 'ALREADY_CONFIRMED', `already confirmed (PNR ${b.pnr})`);
        if (b.status === 'PAYMENT_PENDING') throw new ApiError(409, 'PAYMENT_IN_PROGRESS', 'a payment is already in progress');
        if (b.status !== 'HELD') throw new ApiError(409, 'NOT_PAYABLE', `booking is ${b.status}`);
        if (new Date(b.hold_expires_at) <= new Date()) throw new ApiError(409, 'HOLD_EXPIRED', 'the seat hold expired; reserve again');
        const n = (await c.query(`SELECT count(*)::int AS n FROM payments WHERE booking_id = $1 AND kind = 'CHARGE'`, [bookingId])).rows[0].n + 1;
        const paymentId = `pay_${randomBytes(6).toString('hex')}`;
        const key = `charge:${bookingId}:${n}`; // stable per attempt: retries of THIS attempt can't double-charge
        await c.query(`INSERT INTO payments (payment_id, booking_id, kind, idempotency_key, amount, method, status) VALUES ($1, $2, 'CHARGE', $3, $4, $5, 'PENDING')`,
          [paymentId, bookingId, key, b.total_amount, source]);
        await c.query(`UPDATE bookings SET status = 'PAYMENT_PENDING', updated_at = now(), version = version + 1 WHERE booking_id = $1`, [bookingId]);
        await this.event(c, bookingId, 'PAYMENT_STARTED', { payment_id: paymentId, amount: b.total_amount, attempt: n });
        return { paymentId, key, amount: b.total_amount };
      });

      // Saga step B: external call (no DB transaction held open while we wait on the network).
      const result = await this.gateway.charge({ idempotency_key: attempt.key, amount: attempt.amount, source });
      return this.onChargeResult(bookingId, attempt.paymentId, result);
    });
  }

  /** Apply a gateway outcome (from the pay request or from the reconciler). */
  async onChargeResult(bookingId, paymentId, result) {
    if (result.status === 'SUCCEEDED') {
      await this.pool.query(`UPDATE payments SET status = 'SUCCEEDED', gateway_ref = $2, updated_at = now() WHERE payment_id = $1`, [paymentId, result.ref]);
      return this.confirm(bookingId, paymentId);
    }
    if (result.status === 'FAILED') {
      await this.pool.query(`UPDATE payments SET status = 'FAILED', error = $2, updated_at = now() WHERE payment_id = $1`, [paymentId, result.error]);
      const b = await withTx(this.pool, async (c) => {
        const row = (await c.query(
          `UPDATE bookings SET status = 'HELD', updated_at = now(), failure_reason = $2 WHERE booking_id = $1 AND status = 'PAYMENT_PENDING' RETURNING *`,
          [bookingId, `payment declined: ${result.error}`])).rows[0];
        await this.event(c, bookingId, 'PAYMENT_DECLINED', { payment_id: paymentId, error: result.error });
        return row;
      });
      throw new ApiError(402, 'PAYMENT_DECLINED', `payment declined (${result.error}); your seats stay held until ${b?.hold_expires_at?.toISOString?.() ?? 'expiry'}`, { booking: b ? this.view(b) : undefined });
    }
    // UNKNOWN (timeout / gateway error): we must not guess. Keep the seats, let the reconciler ask.
    await this.pool.query(`UPDATE payments SET status = 'UNKNOWN', error = $2, updated_at = now() WHERE payment_id = $1`, [paymentId, result.error]);
    await this.event(this.pool, bookingId, 'PAYMENT_UNKNOWN', { payment_id: paymentId, error: result.error });
    const b = (await this.pool.query('SELECT * FROM bookings WHERE booking_id = $1', [bookingId])).rows[0];
    return { status: 202, body: { ...this.view(b), message: 'payment outcome unknown; we will confirm or release automatically' } };
  }

  /** Saga step C. If it fails after the money moved, compensate: refund + release. */
  async confirm(bookingId, paymentId) {
    let confirmed;
    try {
      confirmed = await withTx(this.pool, async (c) => {
        const b = (await c.query('SELECT * FROM bookings WHERE booking_id = $1 FOR UPDATE', [bookingId])).rows[0];
        if (b.status === 'CONFIRMED') return { b, already: true };
        if (b.status !== 'PAYMENT_PENDING') throw new Error(`booking is ${b.status}`);
        const f = await this.flight(c, b.flight_id);
        if (f.status !== 'SCHEDULED') throw new Error(`flight ${f.flight_no} was ${f.status.toLowerCase()} by the airline`);
        if (b.seat_numbers) {
          const upd = await c.query(
            `UPDATE seats SET status = 'BOOKED', version = version + 1 WHERE flight_id = $1 AND booking_id = $2 AND status = 'HELD'`, [b.flight_id, bookingId]);
          if (upd.rowCount !== b.pax_count) throw new Error('held seats no longer belong to this booking');
        }
        await c.query('UPDATE cabin_inventory SET held = held - $3, sold = sold + $3 WHERE flight_id = $1 AND cabin = $2', [b.flight_id, b.cabin, b.pax_count]);
        let row;
        for (let i = 0; i < 5 && !row; i++) { // PNR collisions are rare; retry on unique violation
          try {
            await c.query('SAVEPOINT pnr');
            row = (await c.query(`UPDATE bookings SET status = 'CONFIRMED', pnr = $2, updated_at = now(), failure_reason = NULL, version = version + 1 WHERE booking_id = $1 RETURNING *`, [bookingId, newPnr()])).rows[0];
          } catch (err) {
            if (err.code !== '23505') throw err;
            await c.query('ROLLBACK TO SAVEPOINT pnr');
          }
        }
        await this.event(c, bookingId, 'CONFIRMED', { pnr: row.pnr, payment_id: paymentId });
        await this.publish(c, 'BOOKING_CONFIRMED', { booking_id: bookingId, user_id: row.user_id, pnr: row.pnr, flight_no: f.flight_no, departs_at: f.departs_at, seats: row.seat_numbers, amount: row.total_amount });
        return { b: row };
      });
    } catch (err) {
      return this.compensateAfterPayment(bookingId, paymentId, err.message);
    }
    if (confirmed.b.seat_numbers) await this.inventory.unlockSeats(confirmed.b.flight_id, confirmed.b.seat_numbers, bookingId); // DB says BOOKED now
    return { status: 200, body: this.view(confirmed.b) };
  }

  async compensateAfterPayment(bookingId, paymentId, reason) {
    const pay = (await this.pool.query('SELECT * FROM payments WHERE payment_id = $1', [paymentId])).rows[0];
    const refund = await this.refund(bookingId, pay, pay.amount, `refund:${paymentId}`);
    await this.release(bookingId, ['PAYMENT_PENDING', 'HELD'], 'REFUNDED_FAILED', `confirmation failed after payment: ${reason}; refunded`, { refund });
    const b = (await this.pool.query('SELECT * FROM bookings WHERE booking_id = $1', [bookingId])).rows[0];
    throw new ApiError(409, 'BOOKING_FAILED_REFUNDED', `${reason}. Your payment was refunded.`, { booking: this.view(b), refund });
  }

  async refund(bookingId, chargePayment, amount, key) {
    if (amount <= 0) return { status: 'NONE', amount: 0 };
    const refundId = `pay_${randomBytes(6).toString('hex')}`;
    await this.pool.query(
      `INSERT INTO payments (payment_id, booking_id, kind, idempotency_key, amount, status, gateway_ref) VALUES ($1, $2, 'REFUND', $3, $4, 'PENDING', $5)
       ON CONFLICT (idempotency_key) DO NOTHING`, [refundId, bookingId, key, amount, chargePayment.gateway_ref]);
    const r = await this.gateway.refund({ idempotency_key: key, charge_id: chargePayment.gateway_ref, amount });
    await this.pool.query(`UPDATE payments SET status = $2, error = $3, updated_at = now() WHERE idempotency_key = $1`, [key, r.status, r.error ?? null]);
    await this.event(this.pool, bookingId, `REFUND_${r.status}`, { amount, key });
    return { status: r.status, amount };
  }

  // ================================================================ releases (expiry / failure / cancel)

  /** Seats back to AVAILABLE, counters back, booking to `toStatus`. Idempotent. */
  async release(bookingId, fromStatuses, toStatus, reason, detail = {}) {
    const out = await withTx(this.pool, async (c) => {
      const b = (await c.query('SELECT * FROM bookings WHERE booking_id = $1 FOR UPDATE', [bookingId])).rows[0];
      if (!b || !fromStatuses.includes(b.status)) return null;
      const freed = (await c.query(
        `UPDATE seats SET status = 'AVAILABLE', booking_id = NULL, version = version + 1 WHERE flight_id = $1 AND booking_id = $2 RETURNING ordinal`,
        [b.flight_id, bookingId])).rows.map((r) => r.ordinal);
      const counter = b.status === 'CONFIRMED' ? 'sold' : 'held';
      await c.query(`UPDATE cabin_inventory SET ${counter} = ${counter} - $3 WHERE flight_id = $1 AND cabin = $2`, [b.flight_id, b.cabin, b.pax_count]);
      const row = (await c.query(`UPDATE bookings SET status = $2, failure_reason = $3, updated_at = now(), version = version + 1 WHERE booking_id = $1 RETURNING *`,
        [bookingId, toStatus, reason])).rows[0];
      await this.event(c, bookingId, toStatus, { reason, ...detail });
      await this.publish(c, `BOOKING_${toStatus}`, { booking_id: bookingId, user_id: b.user_id, flight_id: b.flight_id, reason, ...detail });
      return { b: row, freed };
    });
    if (out) {
      await this.inventory.setSeatBits(out.b.flight_id, out.freed, false);
      await this.inventory.adjustAvailability(out.b.flight_id, out.b.cabin, out.b.pax_count);
      if (out.b.seat_numbers) await this.inventory.unlockSeats(out.b.flight_id, out.b.seat_numbers, bookingId);
    }
    return out?.b ?? null;
  }

  async cancel(user, bookingId) {
    const b = (await this.pool.query('SELECT b.*, f.departs_at FROM bookings b JOIN flights f USING (flight_id) WHERE booking_id = $1 AND user_id = $2', [bookingId, user.user_id])).rows[0];
    if (!b) throw new ApiError(404, 'NOT_FOUND', 'booking not found');
    if (b.status === 'HELD') return this.view(await this.release(bookingId, ['HELD'], 'CANCELLED', 'cancelled by customer before payment'));
    if (b.status !== 'CONFIRMED') throw new ApiError(409, 'NOT_CANCELLABLE', `booking is ${b.status}`);
    const { pct, amount } = refundFor({ amount: b.total_amount, departsAt: b.departs_at });
    const released = await this.release(bookingId, ['CONFIRMED'], 'CANCELLED', `cancelled by customer (${pct}% refund)`);
    if (!released) throw new ApiError(409, 'NOT_CANCELLABLE', 'booking changed concurrently');
    const charge = (await this.pool.query(`SELECT * FROM payments WHERE booking_id = $1 AND kind = 'CHARGE' AND status = 'SUCCEEDED'`, [bookingId])).rows[0];
    const refund = await this.refund(bookingId, charge, amount, `refund:cancel:${bookingId}`);
    await this.pool.query('UPDATE bookings SET refund_amount = $2 WHERE booking_id = $1', [bookingId, amount]);
    return { ...this.view({ ...released, refund_amount: amount }), refund: { ...refund, pct } };
  }

  /** Airline cancels a flight: release holds, involuntary full refund for confirmed passengers. */
  async cancelFlight(flightId) {
    await this.pool.query(`UPDATE flights SET status = 'CANCELLED' WHERE flight_id = $1`, [flightId]);
    const { rows } = await this.pool.query(`SELECT booking_id, status, total_amount FROM bookings WHERE flight_id = $1 AND status IN ('HELD', 'CONFIRMED')`, [flightId]);
    for (const b of rows) {
      if (b.status === 'HELD') await this.release(b.booking_id, ['HELD'], 'CANCELLED', 'flight cancelled by airline');
      else {
        await this.release(b.booking_id, ['CONFIRMED'], 'CANCELLED', 'flight cancelled by airline (full refund)');
        const charge = (await this.pool.query(`SELECT * FROM payments WHERE booking_id = $1 AND kind = 'CHARGE' AND status = 'SUCCEEDED'`, [b.booking_id])).rows[0];
        await this.refund(b.booking_id, charge, b.total_amount, `refund:flight-cancel:${b.booking_id}`);
      }
    }
    return { flight_id: Number(flightId), status: 'CANCELLED', affected_bookings: rows.length };
  }

  /** Modify: move a confirmed passenger to another seat in the same cabin. */
  async changeSeat(user, bookingId, from, to) {
    const b = (await this.pool.query('SELECT * FROM bookings WHERE booking_id = $1 AND user_id = $2', [bookingId, user.user_id])).rows[0];
    if (!b) throw new ApiError(404, 'NOT_FOUND', 'booking not found');
    if (b.status !== 'CONFIRMED' || !b.seat_numbers?.includes(from)) throw new ApiError(409, 'NOT_CHANGEABLE', 'seat change needs a confirmed booking holding that seat');
    const taken = await this.inventory.lockSeats(b.flight_id, [to], bookingId, 30_000);
    if (taken) throw new ApiError(409, 'SEAT_UNAVAILABLE', `seat ${to} is not available`);
    try {
      const out = await withTx(this.pool, async (c) => {
        const s = (await c.query('SELECT * FROM seats WHERE flight_id = $1 AND seat_no = $2', [b.flight_id, to])).rows[0];
        if (!s || s.cabin !== b.cabin || s.status !== 'AVAILABLE') throw new ApiError(409, 'SEAT_UNAVAILABLE', `seat ${to} is not available in ${b.cabin}`);
        const took = await c.query(`UPDATE seats SET status = 'BOOKED', booking_id = $3, version = version + 1 WHERE flight_id = $1 AND seat_no = $2 AND version = $4 AND status = 'AVAILABLE'`,
          [b.flight_id, to, bookingId, s.version]);
        if (!took.rowCount) throw new ApiError(409, 'SEAT_UNAVAILABLE', `seat ${to} was just taken`);
        const old = (await c.query(`UPDATE seats SET status = 'AVAILABLE', booking_id = NULL, version = version + 1 WHERE flight_id = $1 AND seat_no = $2 AND booking_id = $3 RETURNING ordinal`,
          [b.flight_id, from, bookingId])).rows[0];
        const row = (await c.query(`UPDATE bookings SET seat_numbers = array_replace(seat_numbers, $2, $3), updated_at = now(), version = version + 1 WHERE booking_id = $1 RETURNING *`,
          [bookingId, from, to])).rows[0];
        await this.event(c, bookingId, 'SEAT_CHANGED', { from, to });
        return { row, newOrdinal: s.ordinal, oldOrdinal: old.ordinal };
      });
      await this.inventory.setSeatBits(b.flight_id, [out.newOrdinal], true);
      await this.inventory.setSeatBits(b.flight_id, [out.oldOrdinal], false);
      return this.view(out.row);
    } finally {
      await this.inventory.unlockSeats(b.flight_id, [to], bookingId);
    }
  }

  // ================================================================ reconciliation (worker)

  /** Ask the gateway what really happened to an UNKNOWN/PENDING charge, then finish the saga. */
  async reconcileCharge(payment) {
    const r = await this.gateway.lookup(payment.idempotency_key);
    if (r.status === 'UNKNOWN') return 'still-unknown';
    try {
      await this.onChargeResult(payment.booking_id, payment.payment_id, r);
    } catch (err) {
      if (!(err instanceof ApiError)) throw err;
    }
    return r.status;
  }

  async getBooking(user, bookingId) {
    const b = (await this.pool.query('SELECT * FROM bookings WHERE booking_id = $1 AND user_id = $2', [bookingId, user.user_id])).rows[0];
    if (!b) throw new ApiError(404, 'NOT_FOUND', 'booking not found');
    const events = (await this.pool.query('SELECT event, detail, created_at FROM booking_events WHERE booking_id = $1 ORDER BY id', [bookingId])).rows;
    const payments = (await this.pool.query('SELECT payment_id, kind, amount, status, error, created_at FROM payments WHERE booking_id = $1 ORDER BY created_at', [bookingId])).rows;
    return { ...this.view(b), payments, events };
  }

  view(b) {
    return {
      booking_id: b.booking_id, pnr: b.pnr, status: b.status, flight_id: Number(b.flight_id), cabin: b.cabin,
      seats: b.seat_numbers, passengers: b.passengers, price_per_pax: b.price_per_pax, total_amount: b.total_amount,
      currency: b.currency, hold_expires_at: b.hold_expires_at, failure_reason: b.failure_reason ?? undefined,
      refund_amount: b.refund_amount ?? undefined,
    };
  }
}
