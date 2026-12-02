// Background jobs.
//   outbox relay      PostgreSQL outbox -> Kafka. Single leader (advisory lock) keeps commit order;
//                     woken by LISTEN/NOTIFY (trigger on insert) instead of polling.
//   accept timeouts   PAID orders the restaurant ignored -> auto-REJECTED (saga refunds)
//   surge             delivery-fee multiplier per H3 res-7 market: open orders vs available couriers
//   stale couriers    AVAILABLE couriers silent for 2 min -> OFFLINE
import { latLngToCell } from 'h3-js';
import { config } from '../shared/config.js';
import { createPg, createProducer, createRedis, retry, sleep, withTx } from '../shared/clients.js';
import { transition } from '../shared/orders.js';
import { surgeMultiplier } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM outbox LIMIT 1'));
const redis = createRedis();
const producer = await createProducer();
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const every = (ms, fn) => (async () => { for (;;) { try { await fn(); } catch (e) { console.error('[jobs]', e.message); } await sleep(ms); } })();

// ---------------------------------------------------------------- outbox relay
(async () => {
  const session = await pool.connect();
  while (!(await session.query('SELECT pg_try_advisory_lock(5150) AS ok')).rows[0].ok) await sleep(2000);
  let wake = null;
  session.on('notification', () => wake?.());
  await session.query('LISTEN outbox');
  log('[outbox] leader, listening');
  for (;;) {
    try {
      const n = await withTx(pool, async (c) => {
        const { rows } = await c.query('SELECT * FROM outbox ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED');
        if (!rows.length) return 0;
        const byTopic = new Map();
        for (const r of rows) {
          if (!byTopic.has(r.topic)) byTopic.set(r.topic, []);
          byTopic.get(r.topic).push({ key: r.key, value: JSON.stringify(r.payload), headers: r.trace_id ? { trace_id: r.trace_id } : {} });
        }
        await producer.raw.sendBatch({ topicMessages: [...byTopic].map(([topic, messages]) => ({ topic, messages })) });
        await c.query('DELETE FROM outbox WHERE id = ANY($1)', [rows.map((r) => r.id)]);
        return rows.length;
      });
      if (!n) await new Promise((r) => { wake = r; setTimeout(r, 1000); });
    } catch (e) {
      console.error('[outbox]', e.message);
      await sleep(1000);
    }
  }
})();

// ---------------------------------------------------------------- restaurant accept timeout
every(2000, async () => {
  const { rows } = await pool.query(`SELECT order_id FROM orders WHERE status = 'PAID' AND updated_at < now() - ($1 || ' seconds')::interval LIMIT 50`,
    [String(config.orders.acceptTimeoutS)]);
  for (const { order_id: oid } of rows) {
    await withTx(pool, (c) => transition(c, oid, ['PAID'], 'REJECTED', {
      actor: 'system', sets: { cancel_reason: 'restaurant did not respond' }, event: 'ORDER_REJECTED', detail: { reason: 'restaurant did not respond in time' } }))
      .then(() => log(`[timeout] ${oid}: restaurant did not respond in ${config.orders.acceptTimeoutS}s -> REJECTED`))
      .catch((e) => { if (e.status !== 409) throw e; });
  }
});

// ---------------------------------------------------------------- surge per market cell
every(5000, async () => {
  const demand = new Map();
  const { rows } = await pool.query(
    `SELECT r.lat, r.lon FROM orders o JOIN restaurants r USING (restaurant_id)
      WHERE o.status IN ('PAID', 'ACCEPTED', 'PREPARING', 'READY') AND o.created_at > now() - interval '15 minutes'`);
  for (const r of rows) { const c = latLngToCell(r.lat, r.lon, config.h3.marketRes); demand.set(c, (demand.get(c) ?? 0) + 1); }
  const ids = await redis.zrange(`couriers:${config.city}`, 0, -1);
  const pipe = redis.pipeline();
  for (const x of ids) pipe.hmget(`courier:${x}`, 'status', 'lat', 'lon', 'ts');
  const supply = new Map();
  const now = Date.now();
  for (const [, [status, lat, lon, ts]] of await pipe.exec()) {
    if (status !== 'AVAILABLE' || now - Number(ts) > 60_000) continue;
    const c = latLngToCell(Number(lat), Number(lon), config.h3.marketRes);
    supply.set(c, (supply.get(c) ?? 0) + 1);
  }
  const key = `surge:${config.city}`;
  const m = redis.multi().del(`${key}:tmp`);
  let n = 0;
  for (const [cell, d] of demand) {
    const s = surgeMultiplier(d, supply.get(cell) ?? 0, config.pricing.surgeCap);
    if (s > 1) { m.hset(`${key}:tmp`, cell, s); n++; }
  }
  if (n) m.rename(`${key}:tmp`, key); else m.del(key);
  await m.exec();
});

// ---------------------------------------------------------------- stale couriers
every(15_000, async () => {
  const { rows } = await pool.query(`SELECT courier_id FROM couriers WHERE status = 'AVAILABLE'`);
  for (const { courier_id: cid } of rows) {
    const [ts, cell] = await redis.hmget(`courier:${cid}`, 'ts', 'cell');
    if (Date.now() - Number(ts ?? 0) < 120_000) continue;
    const r = await pool.query(`UPDATE couriers SET status = 'OFFLINE' WHERE courier_id = $1 AND status = 'AVAILABLE'`, [cid]);
    if (r.rowCount) await redis.multi().hset(`courier:${cid}`, 'status', 'OFFLINE').zrem(`couriers:${config.city}`, cid).srem(`cell:${cell}`, cid).exec();
  }
});
log('[jobs] outbox relay, accept timeouts, surge, stale couriers');
