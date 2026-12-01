// Streaming analytics (the "Spark streaming" box): consumes the event streams and feeds back
// into the product in near real time.
//
//   surge heatmap   demand  = ride requests per geohash-6 cell (sliding 5 min window)
//                   supply  = available drivers per cell (latest location per driver)
//                   raw     = surgeMultiplier(demand, supply) -> GAUSSIAN-SMOOTHED over neighbours
//                   -> Redis surge:{region} (pricing reads it on every estimate)
//   scarcity map    "no drivers found" per cell -> where to send drivers (pre-positioning)
//   fraud           the same rider + driver pair completing 3+ trips within 24 h -> flagged
//                   (incentive abuse: friends, or one person with two accounts)
import { config } from '../shared/config.js';
import { createPg, createRedis, kafka, retry } from '../shared/clients.js';
import { smoothSurge, surgeMultiplier } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const demand = [];                 // [{cell, at}]
const drivers = new Map();         // driver_id -> {cell, status, at}
const pairs = new Map();           // rider|driver -> [timestamps]

async function recompute() {
  const now = Date.now();
  while (demand.length && now - demand[0].at > config.pricing.surgeWindowMs) demand.shift();
  const d = new Map();
  for (const x of demand) d.set(x.cell, (d.get(x.cell) ?? 0) + 1);
  const s = new Map();
  for (const [, v] of drivers) if (v.status === 'AVAILABLE' && now - v.at < 60_000) s.set(v.cell, (s.get(v.cell) ?? 0) + 1);
  const raw = new Map();
  for (const [cell, n] of d) {
    const m = surgeMultiplier(n, s.get(cell) ?? 0, config.pricing.surgeCap);
    if (m > 1) raw.set(cell, m);
  }
  const smooth = smoothSurge(raw);
  const key = `surge:${config.region}`;
  const tmp = `${key}:tmp`;
  const multi = redis.multi().del(tmp);
  if (smooth.size) multi.hset(tmp, ...[...smooth].flatMap(([c, m]) => [c, m])).rename(tmp, key);
  else multi.del(key);
  await multi.exec();
  await redis.set(`surge:${config.region}:debug`, JSON.stringify({ demand: Object.fromEntries(d), supply: Object.fromEntries(s), raw: Object.fromEntries(raw) }), 'EX', 60);
}
setInterval(() => recompute().catch((e) => console.error('[analytics]', e.message)), 3000).unref();

async function onTrip(e) {
  if (e.type === 'RIDE_NO_DRIVERS') await redis.hincrby(`scarcity:${config.region}`, e.cell, 1);
  if (e.type !== 'TRIP_COMPLETED') return;
  const k = `${e.rider_id}|${e.driver_id}`;
  const now = Date.now();
  const times = (pairs.get(k) ?? []).filter((t) => now - t < 86_400_000);
  times.push(now);
  pairs.set(k, times);
  if (times.length === 3) {
    await pool.query(`INSERT INTO fraud_flags (kind, rider_id, driver_id, detail) VALUES ('REPEATED_PAIR', $1, $2, $3)`,
      [e.rider_id, e.driver_id, { trips_24h: times.length, last_ride: e.ride_id }]);
    console.log(`[analytics] fraud flag: rider ${e.rider_id} + driver ${e.driver_id} - ${times.length} trips in 24 h`);
  }
}

const consumer = kafka.consumer({ groupId: 'analytics' });
await retry('kafka', () => consumer.connect());
await consumer.subscribe({ topics: [config.topics.dispatch, config.topics.driverLocations, config.topics.trips] });
await consumer.run({
  eachMessage: async ({ topic, message }) => {
    const e = JSON.parse(message.value.toString());
    if (topic === config.topics.dispatch && e.type === 'RIDE_REQUESTED' && !e.rematch) demand.push({ cell: e.cell, at: e.at ?? Date.now() });
    else if (topic === config.topics.driverLocations) drivers.set(e.driver_id, { cell: e.cell, status: e.status, at: e.ts });
    else if (topic === config.topics.trips) await onTrip(e);
  },
});
console.log('[analytics] consuming dispatch, location and trip streams');
