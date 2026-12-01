// Booking API (write path, strongly consistent).
//
//   POST /users                         {name}            -> {user_id, token}
//   GET  /flights/:id/quote?cabin=&pax=                   live price refresh + signed quote (10 min)
//   GET  /flights/:id/seats                               seat map (Redis bitmap)
//   POST /flights/:id/queue                               flash sale: join the waiting room -> ticket
//   GET  /flights/:id/queue/:ticket                       admitted yet?
//   POST /bookings/hold        Idempotency-Key [X-Queue-Ticket]  {flight_id, cabin, passengers[], seats?, quote_token?}
//   POST /bookings/:id/pay     Idempotency-Key           {payment_token}
//   POST /bookings/:id/cancel                             (refund per fare rules)
//   POST /bookings/:id/change-seat                        {from, to}
//   GET  /bookings/:id                                    with payments + audit trail
//   GET  /me/bookings | /me/notifications
//   POST /admin/flights/:id/cancel   X-Admin-Key          airline cancels a flight
import express from 'express';
import { randomBytes } from 'node:crypto';
import { issueToken, verifyToken } from '../shared/auth.js';
import { config } from '../shared/config.js';
import { ApiError, createPg, createRedis, retry } from '../shared/clients.js';
import { InventoryCache } from '../shared/inventoryCache.js';
import { BookingService } from './bookingService.js';
import { GatewayClient } from './gateway.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const svc = new BookingService({
  pool, redis, inventory: new InventoryCache(redis),
  gateway: new GatewayClient({ baseUrl: config.paymentGatewayUrl, timeoutMs: config.payment.timeoutMs }), config,
});

const app = express();
app.use(express.json({ limit: '64kb' }));
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
const send = (res, out) => {
  if (out.replayed) res.set('Idempotent-Replay', 'true');
  res.status(out.status).json(out.body);
};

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

app.post('/users', wrap(async (req, res) => {
  const name = String(req.body?.name ?? '').trim();
  if (!name) throw new ApiError(400, 'BAD_NAME', 'name required');
  const id = `u_${randomBytes(6).toString('hex')}`;
  await pool.query('INSERT INTO users (user_id, name, email) VALUES ($1, $2, $3)', [id, name, req.body?.email ?? null]);
  res.status(201).json({ user_id: id, name, token: issueToken(id, config.authSecret) });
}));

app.get('/flights/:id/quote', wrap(async (req, res) =>
  res.json(await svc.quote(Number(req.params.id), String(req.query.cabin ?? 'ECONOMY'), Number(req.query.pax ?? 1)))));
app.get('/flights/:id/seats', wrap(async (req, res) => res.json(await svc.seatMap(Number(req.params.id)))));

// ---- flash-sale waiting room (FIFO tickets, drained at a fixed rate by the worker) ----
app.post('/flights/:id/queue', auth, wrap(async (req, res) => {
  const f = Number(req.params.id);
  const ticket = await redis.incr(`queue:${f}:tail`);
  await redis.multi().set(`queue:${f}:owner:${ticket}`, req.user.user_id, 'EX', 3600).sadd('queues:active', String(f)).exec();
  const head = Number((await redis.get(`queue:${f}:head`)) ?? 0);
  res.status(201).json({ flight_id: f, ticket, admitted_up_to: head, position: Math.max(0, ticket - head) });
}));
app.get('/flights/:id/queue/:ticket', auth, wrap(async (req, res) => {
  const head = Number((await redis.get(`queue:${req.params.id}:head`)) ?? 0);
  const t = Number(req.params.ticket);
  res.json({ ticket: t, admitted: t <= head, position: Math.max(0, t - head) });
}));

// ---- booking lifecycle ----
app.post('/bookings/hold', auth, wrap(async (req, res) =>
  send(res, await svc.hold(req.user, req.body, req.get('idempotency-key'), req.get('x-queue-ticket')))));
app.post('/bookings/:id/pay', auth, wrap(async (req, res) =>
  send(res, await svc.pay(req.user, req.params.id, req.body, req.get('idempotency-key')))));
app.post('/bookings/:id/cancel', auth, wrap(async (req, res) => res.json(await svc.cancel(req.user, req.params.id))));
app.post('/bookings/:id/change-seat', auth, wrap(async (req, res) => res.json(await svc.changeSeat(req.user, req.params.id, req.body?.from, req.body?.to))));
app.get('/bookings/:id', auth, wrap(async (req, res) => res.json(await svc.getBooking(req.user, req.params.id))));
app.get('/me/bookings', auth, wrap(async (req, res) => {
  const { rows } = await pool.query('SELECT * FROM bookings WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50', [req.user.user_id]);
  res.json(rows.map((b) => svc.view(b)));
}));
app.get('/me/notifications', auth, wrap(async (req, res) =>
  res.json((await redis.lrange(`notifications:${req.user.user_id}`, 0, 49)).map((n) => JSON.parse(n)))));

app.post('/admin/flights/:id/cancel', wrap(async (req, res) => {
  if (req.get('x-admin-key') !== config.authSecret) throw new ApiError(403, 'FORBIDDEN', 'admin only');
  res.json(await svc.cancelFlight(Number(req.params.id)));
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ code: 'BAD_JSON', error: 'invalid JSON' });
  const status = err.status ?? 500;
  if (status >= 500) console.error('[booking]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message, ...err.extra });
});

app.listen(config.bookingPort, () => console.log(`[booking] listening on :${config.bookingPort}`));
