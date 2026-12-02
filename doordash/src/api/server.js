// API service (behind the edge gateway; run 2+ instances). Modules:
//
//   users          POST /users {name, role: CONSUMER|RESTAURANT|COURIER, payment_token?, vehicle?, is_premium?}
//   catalog (write side, CQRS command)
//                  POST  /restaurants                         owner creates a restaurant
//                  PATCH /restaurants/:id                     open/close, prep time, name
//                  POST  /restaurants/:id/items               add a menu item
//                  PATCH /restaurants/:id/items/:itemId       price, sold out, stock
//   discovery (read side, CQRS query)
//                  GET /restaurants?lat&lon&q&cuisine&veg&sort=relevance|nearest|rating|fastest
//                  GET /restaurants/:id/menu                  Redis + request collapsing; CDN-cacheable
//   cart & orders  POST /cart/quote   POST /orders (Idempotency-Key)   GET /orders/:id   POST /orders/:id/cancel
//                  POST /orders/:id/review   GET /me/orders  /me/notifications  /me/rewards
//   restaurant     GET /restaurant/orders   POST /orders/:id/accept {prep_minutes} | reject | preparing | ready
//   courier        POST /couriers/me/online {lat,lon} | offline   GET /couriers/me/delivery
//                  POST /deliveries/:id/pickup {order_id} | deliver {order_id} | cancel
//   admin          POST /admin/coupons   GET /admin/stats  /admin/couriers/:id  /admin/analytics/couriers/:id  /admin/tickets
//   tracing        GET /traces/:id
import express from 'express';
import { latLngToCell } from 'h3-js';
import { randomBytes } from 'node:crypto';
import { issueToken, verifyToken } from '../shared/auth.js';
import { INDEX, loadRestaurant, searchBody, toMenu } from '../shared/catalog.js';
import { clickhouse, createPg, createRedis, es, loadGraph, outbox, retry, sleep, tracer, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { geohashEncode, haversine } from '../shared/geo.js';
import { ApiError, catalogChanged, transition } from '../shared/orders.js';
import { etaBucket, evaluateCoupon, priceOrder, restaurantEtaMin } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM road_edges LIMIT 1'));
const redis = createRedis();
const graph = await loadGraph(pool);
const trace = tracer(redis, `api(${config.instanceId})`);
const id = (p) => `${p}_${randomBytes(6).toString('hex')}`;

const app = express();
app.use(express.json({ limit: '64kb' }));
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
const point = (p, what = 'point') => {
  const lat = Number(p?.lat); const lon = Number(p?.lon);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) throw new ApiError(400, 'BAD_POINT', `${what} needs lat and lon`);
  return { lat, lon };
};
app.use((req, _res, next) => {
  req.traceId = req.get('x-request-id') ?? randomBytes(8).toString('hex');
  next();
});
app.get('/health', (_req, res) => res.json({ ok: true, instance: config.instanceId }));

async function auth(req, _res, next) {
  try {
    const uid = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
    req.user = uid ? (await pool.query('SELECT * FROM users WHERE user_id = $1', [uid])).rows[0] : null;
    if (!req.user) throw new ApiError(401, 'UNAUTHORIZED', 'valid token required');
    next();
  } catch (err) { next(err); }
}
const role = (r) => (req, _res, next) => next(req.user.role === r ? undefined : new ApiError(403, 'FORBIDDEN', `${r.toLowerCase()}s only`));
const admin = (req, _res, next) => next(req.get('x-admin-key') === config.adminKey ? undefined : new ApiError(403, 'FORBIDDEN', 'admin only'));

/** Road distance restaurant -> drop (delivery fee + range check use roads, not crow-flies). */
function roadDistance(a, b) {
  const s = graph.nearestNode(a.lat, a.lon); const d = graph.nearestNode(b.lat, b.lon);
  if (!s || !d || s.distance > 500 || d.distance > 500) throw new ApiError(400, 'OUT_OF_AREA', 'address outside the delivery area');
  if (s.index === d.index) return Math.round(haversine(a.lat, a.lon, b.lat, b.lon));
  const r = graph.route(s.index, d.index, { mode: 'shortest' });
  return r.edges.reduce((sum, e) => sum + graph.edges[e].length_m, 0);
}
const marketCell = (lat, lon) => latLngToCell(lat, lon, config.h3.marketRes);

// ================================================================ users
app.post('/users', wrap(async (req, res) => {
  const { name, role: r = 'CONSUMER', payment_token: tok = 'tok_visa', vehicle = 'BIKE', is_premium: premium = false } = req.body ?? {};
  if (!name || !['CONSUMER', 'RESTAURANT', 'COURIER'].includes(r)) throw new ApiError(400, 'BAD_USER', 'name and role (CONSUMER|RESTAURANT|COURIER) required');
  const uid = id(r.slice(0, 3).toLowerCase());
  await withTx(pool, async (c) => {
    await c.query('INSERT INTO users (user_id, name, role, payment_token, is_premium) VALUES ($1, $2, $3, $4, $5)', [uid, name, r, r === 'CONSUMER' ? tok : null, Boolean(premium)]);
    if (r === 'COURIER') await c.query('INSERT INTO couriers (courier_id, vehicle) VALUES ($1, $2)', [uid, vehicle]);
  });
  res.status(201).json({ user_id: uid, name, role: r, token: issueToken(uid, config.authSecret) });
}));

// ================================================================ catalog: write side (commands)
async function ownRestaurant(req) {
  const r = (await pool.query('SELECT * FROM restaurants WHERE restaurant_id = $1', [req.params.id])).rows[0];
  if (!r || r.owner_id !== req.user.user_id) throw new ApiError(404, 'NOT_FOUND', 'restaurant not found');
  return r;
}
app.post('/restaurants', auth, role('RESTAURANT'), wrap(async (req, res) => {
  const { name, cuisine, description = '', pure_veg: veg = false, avg_prep_min: prep = 15 } = req.body ?? {};
  const loc = point(req.body, 'restaurant');
  if (!name || !cuisine) throw new ApiError(400, 'BAD_RESTAURANT', 'name and cuisine required');
  // Snap the storefront onto the road network (pickup geofence + routing start there).
  const n = graph.nearestNode(loc.lat, loc.lon);
  const rid = id('rst');
  await withTx(pool, async (c) => {
    await c.query(`INSERT INTO restaurants (restaurant_id, owner_id, name, cuisine, description, lat, lon, pure_veg, avg_prep_min)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, [rid, req.user.user_id, name, cuisine, description, graph.nodes[n.index].lat, graph.nodes[n.index].lon, veg, prep]);
    await catalogChanged(c, rid, 'created', req.traceId);
  });
  res.status(201).json({ restaurant_id: rid, lat: graph.nodes[n.index].lat, lon: graph.nodes[n.index].lon });
}));
app.patch('/restaurants/:id', auth, role('RESTAURANT'), wrap(async (req, res) => {
  await ownRestaurant(req);
  const allowed = ['name', 'description', 'is_open', 'avg_prep_min'];
  const sets = Object.entries(req.body ?? {}).filter(([k]) => allowed.includes(k));
  if (!sets.length) throw new ApiError(400, 'NOTHING_TO_UPDATE', `updatable: ${allowed.join(', ')}`);
  const version = await withTx(pool, async (c) => {
    await c.query(`UPDATE restaurants SET ${sets.map(([k], i) => `${k} = $${i + 2}`).join(', ')} WHERE restaurant_id = $1`, [req.params.id, ...sets.map(([, v]) => v)]);
    return catalogChanged(c, req.params.id, 'restaurant updated', req.traceId);
  });
  res.json({ restaurant_id: req.params.id, version });
}));
app.post('/restaurants/:id/items', auth, role('RESTAURANT'), wrap(async (req, res) => {
  await ownRestaurant(req);
  const { name, description = '', category = 'Mains', price, is_veg: veg = false, stock = null } = req.body ?? {};
  if (!name || !Number.isInteger(price) || price <= 0) throw new ApiError(400, 'BAD_ITEM', 'name and integer price (paise) required');
  const iid = id('itm');
  const version = await withTx(pool, async (c) => {
    await c.query('INSERT INTO menu_items (item_id, restaurant_id, name, description, category, price, is_veg, stock) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)',
      [iid, req.params.id, name, description, category, price, veg, stock]);
    return catalogChanged(c, req.params.id, 'item added', req.traceId);
  });
  res.status(201).json({ item_id: iid, version });
}));
app.patch('/restaurants/:id/items/:itemId', auth, role('RESTAURANT'), wrap(async (req, res) => {
  await ownRestaurant(req);
  const allowed = ['name', 'description', 'price', 'available', 'stock'];
  const sets = Object.entries(req.body ?? {}).filter(([k]) => allowed.includes(k));
  if (!sets.length) throw new ApiError(400, 'NOTHING_TO_UPDATE', `updatable: ${allowed.join(', ')}`);
  const version = await withTx(pool, async (c) => {
    const r = await c.query(`UPDATE menu_items SET ${sets.map(([k], i) => `${k} = $${i + 3}`).join(', ')} WHERE item_id = $1 AND restaurant_id = $2`,
      [req.params.itemId, req.params.id, ...sets.map(([, v]) => v)]);
    if (!r.rowCount) throw new ApiError(404, 'NOT_FOUND', 'item not found');
    return catalogChanged(c, req.params.id, 'item updated', req.traceId);
  });
  res.json({ item_id: req.params.itemId, version });
}));

// ================================================================ discovery: read side (queries)
app.get('/restaurants', wrap(async (req, res) => {
  const { lat, lon } = point(req.query, 'location');
  const q = String(req.query.q ?? '').trim().slice(0, 100);
  const sort = ['relevance', 'nearest', 'rating', 'fastest'].includes(req.query.sort) ? req.query.sort : (q ? 'relevance' : 'nearest');
  const veg = req.query.veg === 'true';
  const cuisine = req.query.cuisine ? String(req.query.cuisine) : '';
  const limit = Math.min(Number(req.query.limit ?? 20), 50);
  // Radius contraction: dispatch flagged this market as short of couriers -> only show nearby restaurants.
  const scarce = await redis.get(`scarce:${marketCell(lat, lon)}`);
  const radiusM = scarce ? config.discovery.contractedRadiusM : config.discovery.radiusM;
  // Cache per ~150 m cell + query; the catalog version in the key invalidates every entry on any change.
  const ver = (await redis.get('catalog:version')) ?? '0';
  const key = `disc:${ver}:${geohashEncode(lat, lon, 7)}:${radiusM}:${sort}:${veg}:${cuisine}:${q.toLowerCase()}:${limit}`;
  const hit = await redis.get(key);
  if (hit) return res.set('X-Discovery-Cache', 'HIT').json(JSON.parse(hit));

  const t0 = Date.now();
  const r = await es('POST', `/${INDEX}/_search`, searchBody({ lat, lon, q, cuisine, veg, radiusM }));
  let results = r.hits.hits.map((h) => {
    const d = h._source;
    const distanceM = Math.round(haversine(lat, lon, d.location.lat, d.location.lon));
    const eta = restaurantEtaMin(distanceM, d.avg_prep_min);
    return { restaurant_id: d.restaurant_id, name: d.name, cuisine: d.cuisine, rating: d.rating, pure_veg: d.pure_veg, distance_m: distanceM,
      eta_min: eta, eta_bucket: etaBucket(eta), min_price: d.min_price, score: h._score,
      matched_items: q ? d.items.filter((i) => i.available && i.name.toLowerCase().includes(q.toLowerCase().split(' ')[0])).map((i) => i.name).slice(0, 3) : undefined };
  });
  if (sort === 'nearest') results.sort((a, b) => a.distance_m - b.distance_m);
  if (sort === 'rating') results.sort((a, b) => b.rating - a.rating);
  if (sort === 'fastest') results.sort((a, b) => a.eta_min - b.eta_min);
  results = results.slice(0, limit);
  const body = { radius_m: radiusM, contracted: Boolean(scarce), sort, took_ms: Date.now() - t0, total: r.hits.total.value, results };
  await redis.set(key, JSON.stringify(body), 'EX', config.discovery.cacheTtlS);
  return res.set('X-Discovery-Cache', 'MISS').json(body);
}));

// Menu: Redis (written through by the indexer) -> on a miss, REQUEST COLLAPSING:
//   in-process: concurrent misses in this instance share one promise
//   cross-instance: Redis lock - one instance loads from PostgreSQL, the others wait for the cache
const inflight = new Map();
async function loadMenuOnce(rid) {
  const lockKey = `lock:menu:${rid}`;
  const token = randomBytes(6).toString('hex');
  for (let waited = 0; waited < 3000; waited += 25) {
    const cached = await redis.get(`menu:${rid}`);
    if (cached) return cached;
    if (await redis.set(lockKey, token, 'PX', 5000, 'NX')) {
      try {
        const again = await redis.get(`menu:${rid}`); // filled while we were acquiring?
        if (again) return again;
        const data = await loadRestaurant(pool, rid);
        if (!data) throw new ApiError(404, 'NOT_FOUND', 'restaurant not found');
        await redis.incr('stats:menu_db_loads');
        const json = JSON.stringify(toMenu(data));
        await redis.set(`menu:${rid}`, json, 'EX', 3600);
        return json;
      } finally {
        await redis.eval("if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0", 1, lockKey, token);
      }
    }
    await sleep(25); // someone else is loading it
  }
  throw new ApiError(503, 'BUSY', 'menu temporarily unavailable');
}
app.get('/restaurants/:id/menu', wrap(async (req, res) => {
  await redis.incr('stats:menu_requests');
  const rid = req.params.id;
  let json = await redis.get(`menu:${rid}`);
  if (!json) {
    if (!inflight.has(rid)) inflight.set(rid, loadMenuOnce(rid).finally(() => inflight.delete(rid)));
    json = await inflight.get(rid);
  }
  const { version } = JSON.parse(json);
  const etag = `"menu-${rid}-v${version}"`;
  res.set({ ETag: etag, 'Cache-Control': `public, max-age=${config.discovery.menuCdnTtlS}` });
  if (req.get('if-none-match') === etag) return res.status(304).end();
  return res.type('application/json').send(json);
}));

// ================================================================ cart & orders
/** Price a cart from DATABASE prices (never trust the client's). Used by quote and order. */
async function priceCart(c, user, body, { lock = false } = {}) {
  const drop = point(body?.drop, 'drop');
  const r = (await c.query('SELECT * FROM restaurants WHERE restaurant_id = $1', [body?.restaurant_id])).rows[0];
  if (!r) throw new ApiError(404, 'NOT_FOUND', 'restaurant not found');
  if (!r.is_open) throw new ApiError(409, 'RESTAURANT_CLOSED', `${r.name} is closed`);
  const want = Array.isArray(body.items) ? body.items : [];
  if (!want.length || want.some((i) => !Number.isInteger(i.qty) || i.qty < 1 || i.qty > 20)) throw new ApiError(400, 'BAD_CART', 'items: [{item_id, qty 1-20}]');
  const rows = (await c.query('SELECT * FROM menu_items WHERE item_id = ANY($1) AND restaurant_id = $2', [want.map((i) => i.item_id), r.restaurant_id])).rows;
  const byId = new Map(rows.map((x) => [x.item_id, x]));
  const items = want.map((w) => {
    const m = byId.get(w.item_id);
    if (!m) throw new ApiError(400, 'UNKNOWN_ITEM', `item ${w.item_id} is not on this menu`);
    if (!m.available || m.stock === 0) throw new ApiError(409, 'ITEM_UNAVAILABLE', `${m.name} is sold out`, { item_id: m.item_id });
    return { item_id: m.item_id, name: m.name, price: m.price, qty: w.qty, tracked: m.stock !== null };
  });
  const distanceM = roadDistance(r, drop);
  if (distanceM > config.discovery.radiusM * 1.6) throw new ApiError(400, 'OUT_OF_RANGE', `${(distanceM / 1000).toFixed(1)} km by road: too far to deliver`);
  const surge = Number((await redis.hget(`surge:${config.city}`, marketCell(r.lat, r.lon))) ?? 1);
  const subtotal = items.reduce((s, i) => s + i.price * i.qty, 0);
  let coupon = null;
  let couponRow = null;
  if (body.coupon) {
    couponRow = (await c.query(`SELECT * FROM coupons WHERE code = $1${lock ? ' FOR UPDATE' : ''}`, [String(body.coupon).toUpperCase()])).rows[0];
    const usedByUser = (await c.query(`SELECT count(*)::int AS n FROM coupon_redemptions WHERE code = $1 AND user_id = $2 AND status <> 'RELEASED'`, [couponRow?.code, user.user_id])).rows[0].n;
    const isNewUser = (await c.query(`SELECT count(*)::int AS n FROM orders WHERE consumer_id = $1 AND status = 'DELIVERED'`, [user.user_id])).rows[0].n === 0;
    coupon = evaluateCoupon(couponRow, { subtotal, restaurantId: r.restaurant_id, isNewUser, usedByUser });
  }
  const price = priceOrder({ items, distanceM, surge, premium: user.is_premium, coupon, pricing: config.pricing });
  return { r, drop, items, distanceM, surge, coupon, couponRow, price };
}

app.post('/cart/quote', auth, role('CONSUMER'), wrap(async (req, res) => {
  const q = await priceCart(pool, req.user, req.body);
  res.json({ restaurant: q.r.name, distance_m: q.distanceM, surge: q.surge, ...q.price, coupon: q.coupon && { code: q.couponRow?.code, ...q.coupon },
    items: q.items.map(({ tracked, ...i }) => i) });
}));

app.post('/orders', auth, role('CONSUMER'), wrap(async (req, res) => {
  // Idempotency: a retried POST (flaky mobile network) returns the first result, never a second order.
  const idem = req.get('idempotency-key');
  const idemKey = idem && `idem:${req.user.user_id}:${idem}`;
  if (idemKey && !(await redis.set(idemKey, 'PENDING', 'EX', 86400, 'NX'))) {
    const prev = await redis.get(idemKey);
    if (prev === 'PENDING') throw new ApiError(409, 'IN_PROGRESS', 'the same request is still being processed');
    return res.status(200).set('Idempotent-Replay', 'true').json(JSON.parse(prev));
  }
  try {
    const order = await withTx(pool, async (c) => {
      const q = await priceCart(c, req.user, req.body, { lock: true });
      if (q.coupon && !q.coupon.ok) throw new ApiError(409, 'COUPON_INVALID', q.coupon.reason);
      // Inventory: atomic conditional decrement; any failure rolls back the earlier ones.
      let soldOut = false;
      for (const it of q.items.filter((i) => i.tracked)) {
        const u = await c.query('UPDATE menu_items SET stock = stock - $2 WHERE item_id = $1 AND stock >= $2 RETURNING stock', [it.item_id, it.qty]);
        if (!u.rowCount) throw new ApiError(409, 'OUT_OF_STOCK', `${it.name}: not enough left`, { item_id: it.item_id });
        if (u.rows[0].stock === 0) soldOut = true;
      }
      const oid = id('ord');
      if (q.coupon?.ok) {
        // Global limit enforced by the row lock (FOR UPDATE above) + CHECK constraint as a backstop.
        await c.query('UPDATE coupons SET used_count = used_count + 1 WHERE code = $1', [q.couponRow.code]);
        await c.query(`INSERT INTO coupon_redemptions (order_id, code, user_id, status) VALUES ($1, $2, $3, 'RESERVED')`, [oid, q.couponRow.code, req.user.user_id]);
      }
      const p = q.price;
      const row = (await c.query(
        `INSERT INTO orders (order_id, consumer_id, restaurant_id, items, status, subtotal, discount, delivery_fee, surge_fee, small_order_fee, tax, total, surge,
                             coupon_code, drop_lat, drop_lon, distance_m, trace_id)
         VALUES ($1, $2, $3, $4, 'CREATED', $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17) RETURNING *`,
        [oid, req.user.user_id, q.r.restaurant_id, JSON.stringify(q.items.map(({ tracked, ...i }) => i)), p.subtotal, p.discount, p.delivery_fee, p.surge_fee,
          p.small_order_fee, p.tax, p.total, q.surge, q.coupon?.ok ? q.couponRow.code : null, q.drop.lat, q.drop.lon, q.distanceM, req.traceId])).rows[0];
      await c.query(`INSERT INTO order_history (order_id, status, actor) VALUES ($1, 'CREATED', 'consumer')`, [oid]);
      await outbox(c, config.topics.orders, oid, { type: 'ORDER_CREATED', order_id: oid, consumer_id: req.user.user_id, restaurant_id: q.r.restaurant_id, total: p.total }, req.traceId);
      if (soldOut) await catalogChanged(c, q.r.restaurant_id, 'sold out', req.traceId);
      return row;
    });
    await trace(req.traceId, 'order.created', { order_id: order.order_id, total: order.total });
    const out = orderView(order);
    if (idemKey) await redis.set(idemKey, JSON.stringify(out), 'EX', 86400);
    return res.status(201).json(out);
  } catch (err) {
    if (idemKey) await redis.del(idemKey);
    throw err;
  }
}));

function orderView(o, history) {
  return {
    order_id: o.order_id, status: o.status, restaurant_id: o.restaurant_id, consumer_id: o.consumer_id, courier_id: o.courier_id, delivery_id: o.delivery_id,
    items: o.items, bill: { subtotal: o.subtotal, discount: o.discount, delivery_fee: o.delivery_fee, surge_fee: o.surge_fee, small_order_fee: o.small_order_fee, tax: o.tax, total: o.total },
    surge: Number(o.surge), coupon: o.coupon_code, distance_m: o.distance_m, ready_at: o.ready_at, payment_status: o.payment_status,
    refund_amount: o.refund_amount, refund_status: o.refund_status, cancel_reason: o.cancel_reason, reward_points: o.reward_points,
    trace_id: o.trace_id, created_at: o.created_at, ...(history && { history }),
  };
}
async function orderFor(req) {
  const o = (await pool.query(
    'SELECT o.*, r.owner_id FROM orders o JOIN restaurants r USING (restaurant_id) WHERE o.order_id = $1', [req.params.id])).rows[0];
  const u = req.user.user_id;
  if (!o || (o.consumer_id !== u && o.owner_id !== u && o.courier_id !== u)) throw new ApiError(404, 'NOT_FOUND', 'order not found');
  return o;
}
app.get('/orders/:id', auth, wrap(async (req, res) => {
  const o = await orderFor(req);
  const history = (await pool.query('SELECT status, actor, detail, at FROM order_history WHERE order_id = $1 ORDER BY at', [o.order_id])).rows;
  res.json(orderView(o, history));
}));

app.post('/orders/:id/cancel', auth, role('CONSUMER'), wrap(async (req, res) => {
  const o = await orderFor(req);
  const row = await withTx(pool, async (c) => {
    const cur = (await c.query('SELECT status FROM orders WHERE order_id = $1 FOR UPDATE', [o.order_id])).rows[0];
    if (cur.status === 'PICKED_UP') throw new ApiError(409, 'ON_THE_WAY', 'your food is already on the way');
    return transition(c, o.order_id, ['CREATED', 'PAID', 'ACCEPTED', 'PREPARING', 'READY'], 'CANCELLING', {
      actor: 'consumer', sets: { status_before_cancel: cur.status, cancel_reason: req.body?.reason ?? 'consumer cancelled' },
      event: 'ORDER_CANCEL_REQUESTED', detail: { before: cur.status }, traceId: req.traceId });
  });
  res.status(202).json(orderView(row)); // the cancel saga (refund, stop cooking, release, roll back points) runs async
}));

app.post('/orders/:id/review', auth, role('CONSUMER'), wrap(async (req, res) => {
  const o = await orderFor(req);
  if (o.status !== 'DELIVERED') throw new ApiError(409, 'NOT_DELIVERED', 'review after delivery');
  const { restaurant_stars: rs, courier_stars: cs, comment } = req.body ?? {};
  const ok = (s) => s === undefined || (Number.isInteger(s) && s >= 1 && s <= 5);
  if (!ok(rs) || !ok(cs)) throw new ApiError(400, 'BAD_STARS', 'stars must be 1-5');
  await withTx(pool, async (c) => {
    if (rs) {
      const ins = await c.query(`INSERT INTO reviews (order_id, target_type, target_id, from_user, stars, comment) VALUES ($1, 'RESTAURANT', $2, $3, $4, $5) ON CONFLICT DO NOTHING`,
        [o.order_id, o.restaurant_id, req.user.user_id, rs, comment ?? null]);
      if (!ins.rowCount) throw new ApiError(409, 'ALREADY_REVIEWED', 'already reviewed');
      await c.query('UPDATE restaurants SET rating_avg = ROUND((rating_avg * rating_count + $2) / (rating_count + 1), 2), rating_count = rating_count + 1 WHERE restaurant_id = $1', [o.restaurant_id, rs]);
      await catalogChanged(c, o.restaurant_id, 'rated', req.traceId);
    }
    if (cs && o.courier_id) {
      await c.query(`INSERT INTO reviews (order_id, target_type, target_id, from_user, stars) VALUES ($1, 'COURIER', $2, $3, $4) ON CONFLICT DO NOTHING`, [o.order_id, o.courier_id, req.user.user_id, cs]);
      await c.query('UPDATE couriers SET rating_avg = ROUND((rating_avg * rating_count + $2) / (rating_count + 1), 2), rating_count = rating_count + 1 WHERE courier_id = $1', [o.courier_id, cs]);
    }
  });
  const r = (await pool.query('SELECT rating_avg, rating_count FROM restaurants WHERE restaurant_id = $1', [o.restaurant_id])).rows[0];
  res.status(201).json({ restaurant_rating: Number(r.rating_avg), ratings: r.rating_count });
}));

app.get('/me/orders', auth, wrap(async (req, res) => {
  const { rows } = await pool.query('SELECT * FROM orders WHERE consumer_id = $1 ORDER BY created_at DESC LIMIT 20', [req.user.user_id]);
  res.json(rows.map((o) => orderView(o)));
}));
app.get('/me/notifications', auth, wrap(async (req, res) => {
  res.json((await pool.query('SELECT kind, title, body, channel, created_at FROM notifications WHERE user_id = $1 ORDER BY id DESC LIMIT 50', [req.user.user_id])).rows);
}));
app.get('/me/rewards', auth, wrap(async (req, res) => {
  const ledger = (await pool.query('SELECT order_id, points, reason FROM reward_ledger WHERE user_id = $1 ORDER BY id', [req.user.user_id])).rows;
  res.json({ balance: ledger.reduce((s, l) => s + l.points, 0), ledger });
}));

// ================================================================ restaurant tablet
app.get('/restaurant/orders', auth, role('RESTAURANT'), wrap(async (req, res) => {
  const status = String(req.query.status ?? 'PAID').split(',');
  res.json((await pool.query(`SELECT o.* FROM orders o JOIN restaurants r USING (restaurant_id) WHERE r.owner_id = $1 AND o.status = ANY($2) ORDER BY o.created_at`,
    [req.user.user_id, status])).rows.map((o) => orderView(o)));
}));
const restaurantAction = (path, fn) => app.post(`/orders/:id/${path}`, auth, role('RESTAURANT'), wrap(async (req, res) => {
  const o = await orderFor(req);
  if (o.owner_id !== req.user.user_id) throw new ApiError(404, 'NOT_FOUND', 'order not found');
  res.json(orderView(await withTx(pool, (c) => fn(c, o, req))));
}));
restaurantAction('accept', async (c, o, req) => {
  const prep = Number(req.body?.prep_minutes ?? 15);
  if (!(prep >= 0 && prep <= 120)) throw new ApiError(400, 'BAD_PREP', 'prep_minutes 0-120');
  const readyAt = new Date(Date.now() + prep * 60_000);
  const row = await transition(c, o.order_id, ['PAID'], 'ACCEPTED', { actor: 'restaurant', sets: { prep_minutes: prep, ready_at: readyAt },
    event: 'ORDER_ACCEPTED', detail: { prep_minutes: prep, ready_at: readyAt.toISOString() }, traceId: o.trace_id });
  // Just-in-time dispatch: don't grab a courier now (they'd wait at the counter); queue until ready_at - lead.
  await c.query('INSERT INTO dispatch_queue (order_id, due_at) VALUES ($1, $2) ON CONFLICT DO NOTHING',
    [o.order_id, new Date(readyAt.getTime() - config.dispatch.pickupLeadS * 1000)]);
  return row;
});
restaurantAction('reject', (c, o, req) => transition(c, o.order_id, ['PAID'], 'REJECTED', {
  actor: 'restaurant', sets: { cancel_reason: req.body?.reason ?? 'restaurant rejected' }, event: 'ORDER_REJECTED', detail: { reason: req.body?.reason ?? 'rejected' } }));
restaurantAction('preparing', (c, o) => transition(c, o.order_id, ['ACCEPTED'], 'PREPARING', { actor: 'restaurant', event: 'ORDER_PREPARING' }));
restaurantAction('ready', async (c, o) => {
  const row = await transition(c, o.order_id, ['ACCEPTED', 'PREPARING'], 'READY', { actor: 'restaurant', event: 'ORDER_READY' });
  await c.query('UPDATE dispatch_queue SET due_at = now() WHERE order_id = $1', [o.order_id]); // ready early: dispatch now
  return row;
});

// ================================================================ courier app
app.post('/couriers/me/online', auth, role('COURIER'), wrap(async (req, res) => {
  const p = point(req.body);
  const c = (await pool.query(`UPDATE couriers SET status = 'AVAILABLE' WHERE courier_id = $1 AND status = 'OFFLINE' RETURNING *`, [req.user.user_id])).rows[0]
    ?? (await pool.query('SELECT * FROM couriers WHERE courier_id = $1', [req.user.user_id])).rows[0];
  const cell = latLngToCell(p.lat, p.lon, config.h3.cellRes);
  const prev = await redis.hget(`courier:${c.courier_id}`, 'cell');
  const m = redis.multi()
    .hset(`courier:${c.courier_id}`, { status: c.status, vehicle: c.vehicle, rating: c.rating_avg, lat: p.lat, lon: p.lon, raw_lat: p.lat, raw_lon: p.lon, ts: Date.now(), cell })
    .geoadd(`couriers:${config.city}`, p.lon, p.lat, c.courier_id)
    .sadd(`cell:${cell}`, c.courier_id);
  if (prev && prev !== cell) m.srem(`cell:${prev}`, c.courier_id);
  await m.exec();
  res.json({ courier_id: c.courier_id, status: c.status, cell });
}));
app.post('/couriers/me/offline', auth, role('COURIER'), wrap(async (req, res) => {
  const r = await pool.query(`UPDATE couriers SET status = 'OFFLINE' WHERE courier_id = $1 AND status = 'AVAILABLE' RETURNING courier_id`, [req.user.user_id]);
  if (!r.rowCount) throw new ApiError(409, 'ON_DELIVERY', 'finish the current delivery first');
  const cell = await redis.hget(`courier:${req.user.user_id}`, 'cell');
  await redis.multi().hset(`courier:${req.user.user_id}`, 'status', 'OFFLINE').zrem(`couriers:${config.city}`, req.user.user_id).srem(`cell:${cell}`, req.user.user_id).exec();
  res.json({ status: 'OFFLINE' });
}));
app.get('/couriers/me/delivery', auth, role('COURIER'), wrap(async (req, res) => {
  const d = (await pool.query(`SELECT * FROM deliveries WHERE courier_id = $1 AND status IN ('ASSIGNED', 'PICKED_UP')`, [req.user.user_id])).rows[0];
  if (!d) return res.json(null);
  const orders = (await pool.query('SELECT order_id, status, drop_lat, drop_lon, items FROM orders WHERE order_id = ANY($1)', [d.order_ids])).rows;
  return res.json({ ...d, orders });
}));

async function myDelivery(req) {
  const d = (await pool.query('SELECT * FROM deliveries WHERE delivery_id = $1', [req.params.id])).rows[0];
  if (!d || d.courier_id !== req.user.user_id) throw new ApiError(404, 'NOT_FOUND', 'delivery not found');
  return d;
}
/** Geofence on the SNAPPED position (GPS drift would otherwise put a courier "inside" the restaurant from across the street). */
async function assertNear(courierId, target, what) {
  const h = await redis.hgetall(`courier:${courierId}`);
  const d = h.lat ? haversine(Number(h.lat), Number(h.lon), target.lat, target.lon) : Infinity;
  if (d > config.location.geofenceM) throw new ApiError(409, 'NOT_THERE', `you are ${Math.round(d)} m from the ${what}`, { distance_m: Math.round(d) });
}
app.post('/deliveries/:id/pickup', auth, role('COURIER'), wrap(async (req, res) => {
  const d = await myDelivery(req);
  const o = (await pool.query('SELECT * FROM orders WHERE order_id = $1 AND delivery_id = $2', [req.body?.order_id, d.delivery_id])).rows[0];
  if (!o) throw new ApiError(404, 'NOT_FOUND', 'order not in this delivery');
  const r = (await pool.query('SELECT lat, lon FROM restaurants WHERE restaurant_id = $1', [d.restaurant_id])).rows[0];
  await assertNear(req.user.user_id, r, 'restaurant');
  const { row, left } = await withTx(pool, async (c) => {
    const x = await transition(c, o.order_id, ['READY'], 'PICKED_UP', { actor: 'courier', event: 'ORDER_PICKED_UP', detail: { courier_id: req.user.user_id } });
    const n = (await c.query(`SELECT count(*)::int AS n FROM orders WHERE order_id = ANY($1) AND status IN ('ACCEPTED', 'PREPARING', 'READY')`, [d.order_ids])).rows[0].n;
    if (!n) await c.query(`UPDATE deliveries SET status = 'PICKED_UP', updated_at = now() WHERE delivery_id = $1 AND status = 'ASSIGNED'`, [d.delivery_id]);
    return { row: x, left: n };
  });
  if (!left) await redis.hset(`courier:${req.user.user_id}`, 'phase', 'TO_DROP'); // tracking ETA now = to the drops
  res.json(orderView(row));
}));
app.post('/deliveries/:id/deliver', auth, role('COURIER'), wrap(async (req, res) => {
  const d = await myDelivery(req);
  const o = (await pool.query('SELECT * FROM orders WHERE order_id = $1 AND delivery_id = $2', [req.body?.order_id, d.delivery_id])).rows[0];
  if (!o) throw new ApiError(404, 'NOT_FOUND', 'order not in this delivery');
  await assertNear(req.user.user_id, { lat: o.drop_lat, lon: o.drop_lon }, 'drop location');
  const { row, done } = await withTx(pool, async (c) => {
    const x = await transition(c, o.order_id, ['PICKED_UP'], 'DELIVERED', { actor: 'courier', event: 'ORDER_DELIVERED', detail: { courier_id: req.user.user_id } });
    const left = (await c.query(`SELECT count(*)::int AS n FROM orders WHERE order_id = ANY($1) AND status NOT IN ('DELIVERED', 'CANCELLED', 'CANCELLING')`, [d.order_ids])).rows[0].n;
    if (!left) {
      await c.query(`UPDATE deliveries SET status = 'DONE', updated_at = now() WHERE delivery_id = $1`, [d.delivery_id]);
      await c.query(`UPDATE couriers SET status = 'AVAILABLE', deliveries = deliveries + 1, version = version + 1 WHERE courier_id = $1`, [req.user.user_id]);
    }
    return { row: x, done: !left };
  });
  if (done) {
    await redis.multi().hset(`courier:${req.user.user_id}`, { status: 'AVAILABLE', delivery_id: '', orders: '' })
      .zadd(`courier:${req.user.user_id}:recent`, Date.now(), d.delivery_id).exec();
  }
  res.json({ ...orderView(row), delivery_done: done });
}));
app.post('/deliveries/:id/cancel', auth, role('COURIER'), wrap(async (req, res) => {
  const d = await myDelivery(req);
  // Courier bails before pickup: the delivery goes back to matching (excluding this courier).
  const ok = await withTx(pool, async (c) => {
    const u = await c.query(`UPDATE deliveries SET status = 'MATCHING', courier_id = NULL, updated_at = now() WHERE delivery_id = $1 AND courier_id = $2 AND status = 'ASSIGNED' RETURNING zone`,
      [d.delivery_id, req.user.user_id]);
    if (!u.rowCount) throw new ApiError(409, 'NOT_CANCELLABLE', 'only before pickup');
    await c.query('UPDATE orders SET courier_id = NULL WHERE order_id = ANY($1)', [d.order_ids]);
    await c.query(`UPDATE couriers SET status = 'AVAILABLE' WHERE courier_id = $1`, [req.user.user_id]);
    await c.query(`UPDATE delivery_offers SET status = 'REJECTED' WHERE delivery_id = $1 AND courier_id = $2`, [d.delivery_id, req.user.user_id]);
    await outbox(c, config.topics.dispatch, u.rows[0].zone, { type: 'DELIVERY_REQUESTED', delivery_id: d.delivery_id, rematch: true }, d.trace_id);
    return true;
  });
  await redis.hset(`courier:${req.user.user_id}`, { status: 'AVAILABLE', delivery_id: '', orders: '' });
  res.json({ rematching: ok });
}));

// ================================================================ admin / ops
app.post('/admin/coupons', admin, wrap(async (req, res) => {
  const c = req.body ?? {};
  await pool.query(`INSERT INTO coupons (code, kind, value, max_discount, min_order, restaurant_id, new_users_only, valid_from, valid_to, per_user_limit, total_limit)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
  [String(c.code).toUpperCase(), c.kind, c.value ?? 0, c.max_discount ?? null, c.min_order ?? 0, c.restaurant_id ?? null, Boolean(c.new_users_only),
    c.valid_from ?? null, c.valid_to ?? null, c.per_user_limit ?? 1, c.total_limit ?? null]);
  res.status(201).json(c);
}));
app.get('/admin/coupons/:code', admin, wrap(async (req, res) => res.json((await pool.query('SELECT * FROM coupons WHERE code = $1', [req.params.code.toUpperCase()])).rows[0] ?? null)));
app.get('/admin/stats', admin, wrap(async (_req, res) => {
  const [loads, reqs] = await redis.mget('stats:menu_db_loads', 'stats:menu_requests');
  res.json({ menu_db_loads: Number(loads ?? 0), menu_requests_at_origin: Number(reqs ?? 0) });
}));
app.get('/admin/couriers/:id', admin, wrap(async (req, res) => res.json(await redis.hgetall(`courier:${req.params.id}`))));
app.get('/admin/analytics/couriers/:id', admin, wrap(async (req, res) => {
  const out = await clickhouse(`SELECT count() AS pings, round(avg(drift_m), 1) AS avg_drift_m, round(max(drift_m), 1) AS max_drift_m,
      countIf(drift_m > 10) AS snapped_pings, groupUniqArray(road) AS roads
    FROM courier_pings WHERE courier_id = {cid:String} FORMAT JSON`.replace('{cid:String}', `'${req.params.id.replace(/[^a-z0-9_]/gi, '')}'`));
  res.json(JSON.parse(out).data[0]);
}));
app.get('/admin/tickets', admin, wrap(async (req, res) => res.json((await pool.query('SELECT * FROM support_tickets WHERE order_id = $1', [req.query.order_id])).rows)));
app.get('/admin/surge', admin, wrap(async (_req, res) => res.json(await redis.hgetall(`surge:${config.city}`))));

app.get('/traces/:id', wrap(async (req, res) => {
  const spans = (await redis.lrange(`trace:${req.params.id}`, 0, -1)).map((x) => JSON.parse(x)).sort((a, b) => a.at - b.at);
  const t0 = spans[0]?.at ?? 0;
  res.json(spans.map((s) => ({ ...s, t_ms: s.at - t0 })));
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ code: 'BAD_JSON' });
  if (err.code === '23514' && /coupons/.test(err.message)) return res.status(409).json({ code: 'COUPON_EXHAUSTED', error: 'coupon fully redeemed' });
  const status = err.status ?? 500;
  if (status >= 500) console.error('[api]', err);
  return res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message, ...err.extra });
});
app.listen(config.port, () => console.log(`[api ${config.instanceId}] :${config.port}`));
