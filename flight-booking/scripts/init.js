// Schema + seed data (idempotent).
//   - 4 routes x 4 departures/day x 14 days, A320 layout (8 business + 168 economy), 3% economy overbooking
//   - SD999 flash-sale flights (daily): 20 seats, high_demand (waiting room)
//   - SD777 small flights (daily): 8 economy seats, 25% overbooking (sell limit 10) for unassigned-seat bookings
import { readFile } from 'node:fs/promises';
import { createPg, retry, withTx } from '../src/shared/clients.js';
import { buildSeatMap, sellLimit } from '../src/domain/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));

await pool.query(`INSERT INTO airports (code, city) VALUES ('MAA','Chennai'),('DEL','Delhi'),('BOM','Mumbai'),('BLR','Bengaluru') ON CONFLICT DO NOTHING`);

const A320 = { BUSINESS: { rows: [1, 2], letters: 'ACDF' }, ECONOMY: { rows: [3, 30], letters: 'ABCDEF' } };
const istDate = (offsetDays) => new Date(Date.now() + 5.5 * 3_600_000 + offsetDays * 86_400_000).toISOString().slice(0, 10);

async function addFlight(c, f) {
  const ins = await c.query(
    `INSERT INTO flights (flight_no, airline, origin, destination, departs_at, arrives_at, aircraft, layout, base_fares, overbook_pct, high_demand)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (flight_no, departs_at) DO NOTHING RETURNING flight_id`,
    [f.no, 'SkyDesign Air', f.from, f.to, f.departs, f.arrives, f.aircraft, f.layout, f.fares, f.overbook ?? 0, f.highDemand ?? false]);
  if (!ins.rowCount) return false;
  const id = ins.rows[0].flight_id;
  const seats = buildSeatMap(f.layout);
  await c.query(
    `INSERT INTO seats (flight_id, seat_no, ordinal, cabin, position)
     SELECT $1, * FROM unnest($2::text[], $3::int[], $4::text[], $5::text[])`,
    [id, seats.map((s) => s.seat_no), seats.map((s) => s.ordinal), seats.map((s) => s.cabin), seats.map((s) => s.position)]);
  for (const cabin of Object.keys(f.layout)) {
    const capacity = seats.filter((s) => s.cabin === cabin).length;
    const pct = cabin === 'ECONOMY' ? (f.overbook ?? 0) : 0;
    await c.query('INSERT INTO cabin_inventory (flight_id, cabin, capacity, sell_limit) VALUES ($1, $2, $3, $4)', [id, cabin, capacity, sellLimit(capacity, pct)]);
  }
  return true;
}

let created = 0;
const routes = [['MAA', 'DEL', 160], ['DEL', 'MAA', 160], ['BOM', 'DEL', 125], ['MAA', 'BOM', 110]];
const times = ['06:00', '10:00', '14:30', '19:45'];
await withTx(pool, async (c) => {
  for (let d = 1; d <= 14; d++) {
    const date = istDate(d);
    for (const [ri, [from, to, minutes]] of routes.entries()) {
      for (const [ti, t] of times.entries()) {
        const departs = new Date(`${date}T${t}:00+05:30`);
        const ok = await addFlight(c, {
          no: `SD${100 + ri * 10 + ti}`, from, to, departs, arrives: new Date(departs.getTime() + minutes * 60_000), aircraft: 'A320', layout: A320,
          fares: { ECONOMY: 450000 + ri * 30000 + ti * 15000, BUSINESS: 1800000 + ri * 50000 }, overbook: 3,
        });
        if (ok) created++;
      }
    }
  }
  // Special demo flights, one per day (so the demo can be re-run on untouched flights).
  for (let d = 1; d <= 14; d++) {
    if (await addFlight(c, {
      no: 'SD999', from: 'MAA', to: 'DEL', departs: new Date(`${istDate(d)}T23:00:00+05:30`), arrives: new Date(`${istDate(d + 1)}T01:40:00+05:30`),
      aircraft: 'ATR72-flash', layout: { ECONOMY: { rows: [1, 5], letters: 'ABCD' } }, fares: { ECONOMY: 199900 }, highDemand: true,
    })) created++;
    if (await addFlight(c, {
      no: 'SD777', from: 'BLR', to: 'MAA', departs: new Date(`${istDate(d)}T08:00:00+05:30`), arrives: new Date(`${istDate(d)}T09:00:00+05:30`),
      aircraft: 'Mini', layout: { ECONOMY: { rows: [1, 2], letters: 'ABCD' } }, fares: { ECONOMY: 300000 }, overbook: 25,
    })) created++;
  }
});
const total = (await pool.query('SELECT count(*)::int AS f, (SELECT count(*)::int FROM seats) AS s FROM flights')).rows[0];
console.log(`seed: ${created} flights created (${total.f} flights, ${total.s} seats in total)`);
await pool.end();
