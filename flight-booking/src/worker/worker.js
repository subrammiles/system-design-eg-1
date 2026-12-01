// Background worker.
//
//   expiry        HELD bookings past hold_expires_at -> EXPIRED, seats back to AVAILABLE
//                 (a DB poll, not Redis key-expiry notifications: those are fire-and-forget and
//                 would lose releases if no subscriber is connected at that moment)
//   reconcile     payments with UNKNOWN outcome -> ask the gateway -> finish the saga
//                 (confirm, or release; a captured-but-unbookable charge is refunded)
//   refunds       refunds with UNKNOWN outcome are retried (idempotent key)
//   outbox        transactional outbox -> Redis Stream "booking-events" (single leader)
//   notify        stream consumer: email/SMS (stubbed) + in-app inbox, retries + DLQ
//   admission     flash-sale waiting room: admit N tickets per second, first come first served
//   resync        recompute search's virtual inventory from the DB (fixes any drift)
import { randomUUID } from 'node:crypto';
import { config } from '../shared/config.js';
import { createPg, createRedis, retry, sleep, withTx } from '../shared/clients.js';
import { InventoryCache } from '../shared/inventoryCache.js';
import { BookingService } from '../booking/bookingService.js';
import { GatewayClient } from '../booking/gateway.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const gateway = new GatewayClient({ baseUrl: config.paymentGatewayUrl, timeoutMs: config.payment.timeoutMs });
const svc = new BookingService({ pool, redis, inventory: new InventoryCache(redis), gateway, config });
const STREAM = 'booking-events';
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

async function every(name, ms, fn) {
  for (;;) {
    try {
      await fn();
    } catch (err) {
      console.error(`[${name}]`, err.message);
    }
    await sleep(ms);
  }
}

// ------------------------------------------------------------------ expiry + reconciliation

async function expireHolds() {
  const { rows } = await pool.query(`SELECT booking_id FROM bookings WHERE status = 'HELD' AND hold_expires_at < now() ORDER BY hold_expires_at LIMIT 200`);
  for (const r of rows) {
    const b = await svc.release(r.booking_id, ['HELD'], 'EXPIRED', 'seat hold expired before payment');
    if (b) log(`[expiry] ${r.booking_id} expired, released ${b.seat_numbers?.join(',') ?? `${b.pax_count} seat(s)`}`);
  }
}

async function reconcilePayments() {
  const { rows } = await pool.query(
    `SELECT * FROM payments WHERE kind = 'CHARGE'
        AND (status = 'UNKNOWN' OR (status = 'PENDING' AND updated_at < now() - interval '30 seconds'))
      ORDER BY created_at LIMIT 50`);
  for (const p of rows) {
    const outcome = await svc.reconcileCharge(p);
    log(`[reconcile] ${p.payment_id} (${p.booking_id}): gateway says ${outcome}`);
  }
  const refunds = (await pool.query(`SELECT * FROM payments WHERE kind = 'REFUND' AND status = 'UNKNOWN' LIMIT 50`)).rows;
  for (const r of refunds) {
    const res = await gateway.refund({ idempotency_key: r.idempotency_key, charge_id: r.gateway_ref, amount: r.amount });
    await pool.query(`UPDATE payments SET status = $2, updated_at = now() WHERE payment_id = $1`, [r.payment_id, res.status]);
    log(`[reconcile] refund ${r.payment_id} retried: ${res.status}`);
  }
}

// ------------------------------------------------------------------ outbox -> stream (one leader)

async function outboxLeader() {
  const session = await pool.connect();
  while (!(await session.query('SELECT pg_try_advisory_lock(7331) AS ok')).rows[0].ok) await sleep(2000);
  log('[outbox] leader');
  for (;;) {
    try {
      const n = await withTx(pool, async (c) => {
        const { rows } = await c.query('SELECT id, payload FROM outbox ORDER BY id LIMIT 200 FOR UPDATE SKIP LOCKED');
        if (!rows.length) return 0;
        const p = redis.pipeline();
        for (const r of rows) p.xadd(STREAM, 'MAXLEN', '~', 100000, '*', 'data', JSON.stringify(r.payload));
        await p.exec();
        await c.query('DELETE FROM outbox WHERE id = ANY($1)', [rows.map((r) => r.id)]);
        return rows.length;
      });
      if (!n) await sleep(200);
    } catch (err) {
      console.error('[outbox]', err.message);
      await sleep(1000);
    }
  }
}

// ------------------------------------------------------------------ notifications

const money = (p) => `₹${(p / 100).toLocaleString('en-IN')}`;
function messageFor(e) {
  switch (e.type) {
    case 'BOOKING_CONFIRMED': return `Booking confirmed. PNR ${e.pnr}, ${e.flight_no} departing ${new Date(e.departs_at).toISOString().slice(0, 16).replace('T', ' ')} UTC, seats ${e.seats?.join(', ') ?? 'to be assigned'}. Paid ${money(e.amount)}.`;
    case 'BOOKING_EXPIRED': return 'Your seat hold expired before payment; the seats were released.';
    case 'BOOKING_CANCELLED': return `Booking cancelled: ${e.reason}.`;
    case 'BOOKING_REFUNDED_FAILED': return `We could not complete your booking (${e.reason}).`;
    default: return null;
  }
}

async function notifications() {
  // Dedicated connection: XREADGROUP BLOCK holds its connection for up to 2 s, and every other
  // command on that connection would queue behind it (it stalled the waiting-room ticks).
  const streamRedis = createRedis('redis-stream');
  const group = 'notifiers';
  try {
    await redis.xgroup('CREATE', STREAM, group, '0', 'MKSTREAM');
  } catch (err) {
    if (!String(err.message).includes('BUSYGROUP')) throw err;
  }
  const consumer = `n-${process.pid}`;
  for (;;) {
    try {
      const res = await streamRedis.xreadgroup('GROUP', group, consumer, 'COUNT', 50, 'BLOCK', 2000, 'STREAMS', STREAM, '>');
      for (const [id, fields] of res?.[0]?.[1] ?? []) {
        const e = JSON.parse(fields[1]);
        try {
          const text = messageFor(e);
          if (text && e.user_id && await redis.set(`notified:${e.event_id}`, '1', 'EX', 86400, 'NX')) {
            await redis.multi().lpush(`notifications:${e.user_id}`, JSON.stringify({ type: e.type, text, at: e.at })).ltrim(`notifications:${e.user_id}`, 0, 99).exec();
            log(`[notify] email+sms -> ${e.user_id}: ${text}`);
          }
          await redis.xack(STREAM, group, id);
        } catch (err) {
          if ((await redis.incr(`attempts:${id}`)) >= 5) {
            await redis.xadd(`${STREAM}:dlq`, '*', 'data', fields[1], 'error', err.message);
            await redis.xack(STREAM, group, id);
          }
        }
      }
    } catch (err) {
      console.error('[notify]', err.message);
      await sleep(1000);
    }
  }
}

// ------------------------------------------------------------------ flash-sale admission (leaky bucket)

const ADMIT = `
  local head = tonumber(redis.call('GET', KEYS[1]) or '0')
  local tail = tonumber(redis.call('GET', KEYS[2]) or '0')
  local new = math.min(tail, head + tonumber(ARGV[1]))
  redis.call('SET', KEYS[1], new)
  return new`;
async function admit() {
  const step = Math.max(1, Math.round((config.admission.ratePerSecond * 250) / 1000));
  for (const f of await redis.smembers('queues:active')) {
    await redis.eval(ADMIT, 2, `queue:${f}:head`, `queue:${f}:tail`, step);
  }
}

// ------------------------------------------------------------------ virtual inventory resync

async function resync() {
  const { rows } = await pool.query(
    `SELECT ci.flight_id, ci.cabin, ci.sell_limit - ci.held - ci.sold AS left FROM cabin_inventory ci JOIN flights f USING (flight_id)
      WHERE f.departs_at > now() AND f.departs_at < now() + interval '30 days'`);
  const keys = rows.map((r) => `avail:${r.flight_id}:${r.cabin}`);
  const current = keys.length ? await redis.mget(keys) : [];
  let fixed = 0;
  const p = redis.pipeline();
  rows.forEach((r, i) => {
    if (current[i] !== null && Number(current[i]) !== r.left) {
      p.set(keys[i], r.left);
      fixed++;
    }
  });
  if (fixed) {
    await p.exec();
    log(`[resync] corrected ${fixed} virtual inventory counters`);
  }
}

log(`[worker] started (${randomUUID().slice(0, 8)})`);
every('expiry', config.workerTickMs, expireHolds);
every('reconcile', config.workerTickMs * 2, reconcilePayments);
every('admission', 250, admit);
every('resync', 30_000, resync);
outboxLeader();
notifications();
