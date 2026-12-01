// Search service: the READ path (~95% of traffic). Eventually consistent on purpose.
//
//   schedule list    Redis cache "search:{from}:{to}:{date}", TTL 5 min (schedules rarely change),
//                    filled from the database through a read-only role (a read replica in production)
//   availability     Redis "virtual inventory" counters avail:{flight}:{cabin} - updated after every
//                    hold/release by the booking service, resynced from the DB by the worker
//   price            dynamic price computed from those counters at request time
//   partner fares    external GDS behind a circuit breaker + timeout; if it is down, search still
//                    answers (partial results) instead of hanging
//
// Showing a flight that sold out 2 seconds ago is acceptable here. Booking re-checks everything.
//
//   GET /flights/search?from=MAA&to=DEL&date=2026-12-20&pax=2&cabin=ECONOMY&sort=price|departure&max_price=&airline=
//   GET /airports
import express from 'express';
import { config } from '../shared/config.js';
import { ApiError, createPg, createRedis, retry } from '../shared/clients.js';
import { CircuitBreaker } from '../domain/circuitBreaker.js';
import { dynamicPrice } from '../domain/rules.js';

const readDb = createPg(config.searchDatabaseUrl);
await retry('postgres', () => readDb.query('SELECT 1'));
const redis = createRedis();
const gds = new CircuitBreaker({ name: 'partner-gds', threshold: 3, openMs: 15_000, timeoutMs: config.search.gdsTimeoutMs });
const stats = { requests: 0, cacheHits: 0, gdsCalls: 0, gdsSkipped: 0 };

async function schedule(from, to, date) {
  const key = `search:${from}:${to}:${date}`;
  const cached = await redis.get(key);
  if (cached) {
    stats.cacheHits++;
    return { flights: JSON.parse(cached), cache: 'hit' };
  }
  const { rows } = await readDb.query(
    `SELECT f.flight_id, f.flight_no, f.airline, f.origin, f.destination, f.departs_at, f.arrives_at, f.status, f.base_fares,
            to_char(f.departs_at AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI') AS departs_local,
            json_object_agg(ci.cabin, json_build_object('capacity', ci.capacity, 'sell_limit', ci.sell_limit)) AS cabins
       FROM flights f JOIN cabin_inventory ci USING (flight_id)
      WHERE f.origin = $1 AND f.destination = $2
        -- local calendar day in IST. Cast to timestamp FIRST: date AT TIME ZONE would go via UTC and shift the window 5.5 h.
        AND f.departs_at >= ($3::date::timestamp AT TIME ZONE 'Asia/Kolkata') AND f.departs_at < (($3::date + 1)::timestamp AT TIME ZONE 'Asia/Kolkata')
      GROUP BY f.flight_id ORDER BY f.departs_at`, [from, to, date]);
  await redis.set(key, JSON.stringify(rows), 'EX', config.search.cacheTtlSeconds);
  return { flights: rows, cache: 'miss' };
}

/** Virtual inventory: Redis counters, lazily seeded from the DB. */
async function availability(flights, cabin) {
  const keys = flights.map((f) => `avail:${f.flight_id}:${cabin}`);
  if (!keys.length) return [];
  const vals = await redis.mget(keys);
  const missing = flights.filter((_, i) => vals[i] === null).map((f) => f.flight_id);
  if (missing.length) {
    const { rows } = await readDb.query(
      'SELECT flight_id, sell_limit - held - sold AS left FROM cabin_inventory WHERE flight_id = ANY($1) AND cabin = $2', [missing, cabin]);
    for (const r of rows) {
      await redis.set(`avail:${r.flight_id}:${cabin}`, r.left, 'NX');
      vals[flights.findIndex((f) => f.flight_id === r.flight_id)] = String(r.left);
    }
  }
  return vals.map((v) => (v === null ? null : Number(v)));
}

async function partnerFares(from, to, date) {
  if (gds.state === 'OPEN') {
    stats.gdsSkipped++;
  }
  try {
    stats.gdsCalls++;
    const res = await gds.call(() => fetch(`${config.gdsUrl}/fares?from=${from}&to=${to}&date=${date}`).then((r) => {
      if (!r.ok) throw new Error(`GDS HTTP ${r.status}`);
      return r.json();
    }));
    return { status: 'ok', circuit: gds.state, fares: res };
  } catch (err) {
    return { status: err.code === 'CIRCUIT_OPEN' ? 'skipped (circuit open)' : `failed: ${err.message}`, circuit: gds.state, fares: [] };
  }
}

const app = express();
app.get('/health', (_req, res) => res.json({ ok: true, circuit: gds.state, stats }));

app.get('/airports', async (_req, res, next) => {
  try {
    res.json((await readDb.query('SELECT code, city FROM airports ORDER BY code')).rows);
  } catch (err) {
    next(err);
  }
});

app.get('/flights/search', async (req, res, next) => {
  try {
    stats.requests++;
    const from = String(req.query.from ?? '').toUpperCase();
    const to = String(req.query.to ?? '').toUpperCase();
    const date = String(req.query.date ?? '');
    const pax = Number(req.query.pax ?? 1);
    const cabin = String(req.query.cabin ?? 'ECONOMY').toUpperCase();
    if (!/^[A-Z]{3}$/.test(from) || !/^[A-Z]{3}$/.test(to) || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
      throw new ApiError(400, 'BAD_QUERY', 'from, to (IATA codes) and date (YYYY-MM-DD) required');
    }
    const [{ flights, cache }, partners] = await Promise.all([schedule(from, to, date), partnerFares(from, to, date)]);
    const own = flights.filter((f) => f.cabins[cabin] && f.status === 'SCHEDULED' && new Date(f.departs_at) > new Date());
    const avail = await availability(own, cabin);

    let results = own.map((f, i) => {
      const c = f.cabins[cabin];
      const left = avail[i] ?? 0;
      const used = c.sell_limit - left;
      const { price } = dynamicPrice({ baseFare: f.base_fares[cabin], sold: used, held: 0, capacity: c.capacity, departsAt: f.departs_at });
      return {
        flight_id: f.flight_id, flight_no: f.flight_no, airline: f.airline, departs_at: f.departs_at, departs_local: f.departs_local, arrives_at: f.arrives_at,
        cabin, price, seats_left: left, bookable: true, source: 'own-inventory',
      };
    }).filter((r) => r.seats_left >= pax);
    results.push(...partners.fares.map((p) => ({ ...p, bookable: false, source: 'partner-gds' })));

    if (req.query.max_price) results = results.filter((r) => r.price <= Number(req.query.max_price));
    if (req.query.airline) results = results.filter((r) => r.airline.toLowerCase().includes(String(req.query.airline).toLowerCase()));
    const sort = req.query.sort === 'departure' ? (a, b) => new Date(a.departs_at) - new Date(b.departs_at) : (a, b) => a.price - b.price;
    results.sort(sort);

    res.json({ query: { from, to, date, pax, cabin }, cache, partners: { status: partners.status, circuit: partners.circuit }, results });
  } catch (err) {
    next(err);
  }
});

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  const status = err.status ?? 500;
  if (status >= 500) console.error('[search]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message });
});

app.listen(config.searchPort, () => console.log(`[search] listening on :${config.searchPort}`));
