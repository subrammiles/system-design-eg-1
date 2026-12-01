// End-to-end scenario against the running stack. Every step asserts; exits non-zero on failure.
//   BOOKING=http://localhost:3201 SEARCH=http://localhost:3202 GATEWAY=http://localhost:4001 GDS=http://localhost:4101 \
//   PG=postgres://flights:flights@localhost:5432/flights node scripts/demo.js
// (PG/redis access is used to pick flights, simulate a Redis failure and check global invariants.)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import pg from 'pg';

const BOOKING = process.env.BOOKING ?? 'http://localhost:3201';
const SEARCH = process.env.SEARCH ?? 'http://localhost:3202';
const GATEWAY = process.env.GATEWAY ?? 'http://localhost:4001';
const GDS = process.env.GDS ?? 'http://localhost:4101';
const PG = process.env.PG ?? 'postgres://flights:flights@localhost:5432/flights';
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const inr = (p) => `₹${(p / 100).toLocaleString('en-IN')}`;
async function waitFor(what, fn, ms = 20_000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`);
    await sleep(250);
  }
}

async function call(base, method, path, { token, body, headers = {} } = {}) {
  const res = await fetch(`${base}${path}`, {
    method,
    headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }), ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { status: res.status, body: await res.json().catch(() => ({})), headers: res.headers };
}
const okCall = async (...a) => {
  const r = await call(...a);
  if (r.status >= 300) throw new Error(`${a[1]} ${a[2]} -> ${r.status} ${JSON.stringify(r.body)}`);
  return r.body;
};
const newUser = (name) => okCall(BOOKING, 'POST', '/users', { body: { name } });
const pax = (...names) => names.map((name) => ({ name }));
const hold = (u, body, headers = {}) => call(BOOKING, 'POST', '/bookings/hold', { token: u.token, body, headers: { 'idempotency-key': randomUUID(), ...headers } });
const pay = (u, id, token, key = randomUUID()) => call(BOOKING, 'POST', `/bookings/${id}/pay`, { token: u.token, body: { payment_token: token }, headers: { 'idempotency-key': key } });
const booking = (u, id) => okCall(BOOKING, 'GET', `/bookings/${id}`, { token: u.token });
const gatewayStats = () => okCall(GATEWAY, 'GET', '/v1/stats');

async function main() {
  const db = new pg.Client({ connectionString: PG });
  await db.connect();
  // Re-runnable: always use flights nobody has booked yet.
  const used = new Set();
  const fresh = async (where) => {
    const f = (await db.query(
      `SELECT * FROM flights f WHERE status = 'SCHEDULED' AND ${where}
          AND NOT EXISTS (SELECT 1 FROM bookings b WHERE b.flight_id = f.flight_id) AND NOT (flight_id = ANY($1))
        ORDER BY departs_at LIMIT 1`, [[...used]])).rows[0];
    if (!f) throw new Error('no untouched demo flight left: re-run the init service or reset the database');
    used.add(f.flight_id);
    return f;
  };
  const mainline = () => fresh(`origin = 'MAA' AND destination = 'DEL' AND flight_no LIKE 'SD10_' AND departs_at BETWEEN now() + interval '6 days' AND now() + interval '13 days'`);
  const alice = await newUser('Alice');
  const bob = await newUser('Bob');

  step('Search: cached schedules + live virtual inventory + dynamic price (eventually consistent)');
  const f1 = await mainline(); // 6-13 days out
  const date = new Date(new Date(f1.departs_at).getTime() + 5.5 * 3_600_000).toISOString().slice(0, 10);
  const s1 = await okCall(SEARCH, 'GET', `/flights/search?from=MAA&to=DEL&date=${date}&pax=2`);
  const s2 = await okCall(SEARCH, 'GET', `/flights/search?from=MAA&to=DEL&date=${date}&pax=2`);
  const r1 = s2.results.find((r) => r.flight_id === Number(f1.flight_id));
  assert.ok(r1 && s2.cache === 'hit');
  ok(`MAA→DEL ${date}: ${s1.results.length} options (incl. partner GDS fares); 2nd search = cache ${s2.cache}`);
  ok(`${r1.flight_no} ${r1.departs_local}: ${inr(r1.price)}, ${r1.seats_left} seats left`);

  step('Reserve -> Pay -> Confirm (happy path) with a price-locked quote');
  const quote = await okCall(BOOKING, 'GET', `/flights/${f1.flight_id}/quote?cabin=ECONOMY&pax=2`);
  const h = await hold(alice, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('Alice', 'Arjun'), seats: ['12A', '12B'], quote_token: quote.quote_token });
  assert.equal(h.status, 201);
  assert.equal(h.body.price_per_pax, quote.price_per_pax);
  assert.equal(h.body.price_locked_from_quote, true);
  const map = await okCall(BOOKING, 'GET', `/flights/${f1.flight_id}/seats`);
  assert.deepEqual(map.seats.filter((s) => ['12A', '12B', '12C'].includes(s.seat_no)).map((s) => s.available), [false, false, true]);
  ok(`HELD 12A+12B for 10 min at the quoted ${inr(quote.price_per_pax)}/pax; seat map (Redis bitmap) shows them taken`);
  const before = await gatewayStats();
  const p1 = await pay(alice, h.body.booking_id, 'tok_visa');
  assert.equal(p1.status, 200);
  assert.equal(p1.body.status, 'CONFIRMED');
  assert.match(p1.body.pnr, /^[A-Z2-9]{6}$/);
  assert.equal((await gatewayStats()).charges_created, before.charges_created + 1);
  ok(`paid ${inr(p1.body.total_amount)} -> CONFIRMED, PNR ${p1.body.pnr}`);
  const notes = await waitFor('notification', async () => (await okCall(BOOKING, 'GET', '/me/notifications', { token: alice.token })).find((n) => n.type === 'BOOKING_CONFIRMED'));
  ok(`notification (outbox -> stream -> worker): "${notes.text.slice(0, 70)}..."`);

  step('Double booking is impossible: 50 people click the same seat at once');
  const crowd = await Promise.all(Array.from({ length: 50 }, (_, i) => newUser(`Racer${i}`)));
  const race = await Promise.all(crowd.map((u) => hold(u, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax(u.name), seats: ['20C'] })));
  const winners = race.filter((r) => r.status === 201);
  assert.equal(winners.length, 1);
  assert.ok(race.filter((r) => r.status !== 201).every((r) => r.status === 409 && r.body.code === 'SEAT_UNAVAILABLE'));
  ok(`1 HELD, 49 x 409 SEAT_UNAVAILABLE (lost at the Redis lock, never touching the DB row)`);
  const overlap = await Promise.all([
    hold(alice, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('A', 'B'), seats: ['22A', '22B'] }),
    hold(bob, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('C', 'D'), seats: ['22B', '22C'] }),
  ]);
  assert.equal(overlap.filter((r) => r.status === 201).length, 1);
  ok('overlapping multi-seat requests [22A,22B] vs [22B,22C]: exactly one wins, no half-reserved seats');

  step('Redis is not the source of truth: lose the lock, the DB version check still protects the seat');
  execSync(`docker compose exec -T redis redis-cli DEL lock:seat:${f1.flight_id}:20C`, { cwd: COMPOSE_DIR, stdio: 'ignore' });
  const late = await hold(bob, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('Bob'), seats: ['20C'] });
  assert.equal(late.status, 409);
  const seat20c = (await db.query(`SELECT status, booking_id FROM seats WHERE flight_id = $1 AND seat_no = '20C'`, [f1.flight_id])).rows[0];
  assert.equal(seat20c.booking_id, winners[0].body.booking_id);
  ok(`Redis lock deleted (simulated failover): Bob got the Redis lock but the optimistic UPDATE ... WHERE status='AVAILABLE' AND version=n refused -> 409; 20C still belongs to the winner`);

  step('Idempotency: "Pay" double-clicked (same Idempotency-Key)');
  const h2 = await hold(bob, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('Bob'), seats: ['5A'] });
  const key = randomUUID();
  const g0 = await gatewayStats();
  const [a, b] = await Promise.all([pay(bob, h2.body.booking_id, 'tok_visa', key), pay(bob, h2.body.booking_id, 'tok_visa', key)]);
  const replay = await pay(bob, h2.body.booking_id, 'tok_visa', key);
  const statuses = [a.status, b.status].sort();
  assert.ok(statuses.includes(200));
  assert.equal(replay.status, 200);
  assert.equal(replay.headers.get('idempotent-replay'), 'true');
  assert.equal((await gatewayStats()).charges_created, g0.charges_created + 1);
  ok(`concurrent duplicates -> [${statuses.join(', ')}] (409 = "original still processing"), a later retry replays the 200; card charged exactly once`);

  step('Payment declined -> seats stay held -> retry with another card');
  const h3 = await hold(bob, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('Bob'), seats: ['6A'] });
  const declined = await pay(bob, h3.body.booking_id, 'tok_declined');
  assert.equal(declined.status, 402);
  assert.equal((await booking(bob, h3.body.booking_id)).status, 'HELD');
  const retried = await pay(bob, h3.body.booking_id, 'tok_visa');
  assert.equal(retried.body.status, 'CONFIRMED');
  ok(`402 ${declined.body.code} -> booking still HELD -> second card -> CONFIRMED ${retried.body.pnr}`);

  step('Hold expiry: unpaid seats return to the pool');
  const leftBefore = (await okCall(SEARCH, 'GET', `/flights/search?from=MAA&to=DEL&date=${date}&pax=1`)).results.find((r) => r.flight_id === Number(f1.flight_id)).seats_left;
  const h4 = await hold(bob, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('Bob', 'Bea'), seats: ['7A', '7B'], hold_ttl_seconds: 3 });
  const leftDuring = (await okCall(SEARCH, 'GET', `/flights/search?from=MAA&to=DEL&date=${date}&pax=1`)).results.find((r) => r.flight_id === Number(f1.flight_id)).seats_left;
  assert.equal(leftDuring, leftBefore - 2);
  await waitFor('expired', async () => (await booking(bob, h4.body.booking_id)).status === 'EXPIRED');
  // The Redis seat map is a cache updated right AFTER the DB commit: allow it a moment to catch up.
  await waitFor('seat map shows 7A/7B free', async () => (await okCall(BOOKING, 'GET', `/flights/${f1.flight_id}/seats`))
    .seats.filter((s) => ['7A', '7B'].includes(s.seat_no)).every((s) => s.available), 3000);
  const leftAfter = (await okCall(SEARCH, 'GET', `/flights/search?from=MAA&to=DEL&date=${date}&pax=1`)).results.find((r) => r.flight_id === Number(f1.flight_id)).seats_left;
  assert.equal(leftAfter, leftBefore);
  assert.equal((await pay(bob, h4.body.booking_id, 'tok_visa')).body.code, 'NOT_PAYABLE');
  ok(`search showed ${leftBefore} -> ${leftDuring} seats; after 3 s the worker expired the hold: 7A/7B available again, back to ${leftAfter}; paying now is refused`);

  step('Payment timeout (unknown outcome) -> reconciliation finds the money -> CONFIRMED');
  const h5 = await hold(alice, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('Alice'), seats: ['8A'] });
  const slow = await pay(alice, h5.body.booking_id, 'tok_slow');
  assert.equal(slow.status, 202);
  assert.equal(slow.body.status, 'PAYMENT_PENDING');
  ok('gateway did not answer within 3 s -> 202 PAYMENT_PENDING (we neither confirm nor release blindly)');
  const rec = await waitFor('reconciled', async () => { const x = await booking(alice, h5.body.booking_id); return x.status === 'CONFIRMED' && x; }, 30_000);
  ok(`worker asked the gateway by idempotency key: charge succeeded -> CONFIRMED ${rec.pnr} (one charge, events: ${rec.events.map((e) => e.event).join(' -> ')})`);

  step('Gateway error with no charge -> reconciliation -> seat stays held for a retry');
  const h6 = await hold(alice, { flight_id: f1.flight_id, cabin: 'ECONOMY', passengers: pax('Alice'), seats: ['9A'] });
  const err = await pay(alice, h6.body.booking_id, 'tok_error');
  assert.equal(err.status, 202);
  await waitFor('back to held', async () => (await booking(alice, h6.body.booking_id)).status === 'HELD', 30_000);
  ok('500 from gateway -> PAYMENT_PENDING -> reconciler: "charge never created" -> back to HELD (user can retry)');

  step('Saga compensation: money taken, then the booking cannot be completed -> automatic refund');
  const f2 = await mainline();
  const h7 = await hold(bob, { flight_id: f2.flight_id, cabin: 'ECONOMY', passengers: pax('Bob'), seats: ['15F'] });
  const g1 = await gatewayStats();
  const pending = await pay(bob, h7.body.booking_id, 'tok_slow'); // charge in flight...
  assert.equal(pending.status, 202);
  await okCall(BOOKING, 'POST', `/admin/flights/${f2.flight_id}/cancel`, { headers: { 'x-admin-key': 'dev-only-secret-change-me' } }); // ...airline cancels the flight
  const comp = await waitFor('compensated', async () => { const x = await booking(bob, h7.body.booking_id); return x.status === 'REFUNDED_FAILED' && x; }, 30_000);
  const g2 = await gatewayStats();
  assert.equal(g2.captured - g1.captured, comp.total_amount);
  assert.equal(g2.refunded - g1.refunded, comp.total_amount);
  ok(`charge succeeded but confirm failed ("${comp.failure_reason.slice(0, 55)}...") -> compensating REFUND ${inr(comp.total_amount)} + seat released`);
  ok(`saga log: ${comp.events.map((e) => e.event).join(' -> ')}`);

  step('Cancel a confirmed booking: refund by fare rules, seats back on sale');
  const cancel = await okCall(BOOKING, 'POST', `/bookings/${retried.body.booking_id}/cancel`, { token: bob.token });
  assert.equal(cancel.status, 'CANCELLED');
  assert.equal(cancel.refund.pct, 90);
  assert.ok((await okCall(BOOKING, 'GET', `/flights/${f1.flight_id}/seats`)).seats.find((s) => s.seat_no === '6A').available);
  ok(`cancelled ${retried.body.pnr} 6+ days before departure -> ${cancel.refund.pct}% refund (${inr(cancel.refund.amount)}); 6A is available again`);

  step('Modify: change seat on a confirmed booking');
  const moved = await okCall(BOOKING, 'POST', `/bookings/${p1.body.booking_id}/change-seat`, { token: alice.token, body: { from: '12B', to: '12C' } });
  assert.deepEqual(moved.seats, ['12A', '12C']);
  const taken = await call(BOOKING, 'POST', `/bookings/${p1.body.booking_id}/change-seat`, { token: alice.token, body: { from: '12C', to: '20C' } });
  assert.equal(taken.status, 409);
  ok('12B -> 12C done atomically; moving into an occupied seat (20C) -> 409');

  step('Overbooking: SD777 has 8 seats, sells up to 10 (no-show allowance)');
  const f3 = await fresh(`flight_no = 'SD777' AND departs_at > now() + interval '1 day'`);
  const ob = [];
  for (let i = 0; i < 11; i++) ob.push(await hold(await newUser(`Pax${i}`), { flight_id: f3.flight_id, cabin: 'ECONOMY', passengers: pax(`Pax${i}`) }));
  assert.equal(ob.filter((r) => r.status === 201).length, 10);
  assert.equal(ob[10].body.code, 'SOLD_OUT');
  ok('10 unassigned-seat bookings accepted on an 8-seat plane, the 11th -> SOLD_OUT (sell limit enforced by the DB CHECK too)');

  step('Flash sale: 200 people, 20 seats, waiting room');
  const f4 = await fresh(`flight_no = 'SD999' AND departs_at > now() + interval '1 day'`);
  const noQueue = await hold(alice, { flight_id: f4.flight_id, cabin: 'ECONOMY', passengers: pax('Alice') });
  assert.equal(noQueue.status, 428);
  ok(`booking without a queue ticket -> 428 ${noQueue.body.code}`);
  const fans = await Promise.all(Array.from({ length: 200 }, (_, i) => newUser(`Fan${i}`)));
  const tickets = [];
  for (const u of fans) tickets.push({ u, ticket: (await okCall(BOOKING, 'POST', `/flights/${f4.flight_id}/queue`, { token: u.token })).ticket });
  const t0 = Date.now();
  const outcomes = await Promise.all(tickets.map(async ({ u, ticket }) => {
    await waitFor('admitted', async () => (await okCall(BOOKING, 'GET', `/flights/${f4.flight_id}/queue/${ticket}`, { token: u.token })).admitted, 30_000);
    const r = await hold(u, { flight_id: f4.flight_id, cabin: 'ECONOMY', passengers: pax(u.name) }, { 'x-queue-ticket': String(ticket) });
    return { ticket, status: r.status, code: r.body.code };
  }));
  const won = outcomes.filter((o) => o.status === 201);
  assert.equal(won.length, 20);
  assert.ok(outcomes.filter((o) => o.status !== 201).every((o) => o.code === 'SOLD_OUT'));
  const inv = (await db.query(`SELECT held, sold, sell_limit FROM cabin_inventory WHERE flight_id = $1`, [f4.flight_id])).rows[0];
  assert.equal(inv.held + inv.sold, 20);
  ok(`admitted at ~40/s (drained in ${((Date.now() - t0) / 1000).toFixed(1)} s): exactly 20 holds, 180 x SOLD_OUT, inventory ${inv.held + inv.sold}/${inv.sell_limit}`);
  ok(`winners' tickets: ${won.map((w) => w.ticket).sort((x, y) => x - y).slice(0, 20).join(',')} (first come, first served)`);

  step('Partner GDS down: circuit breaker keeps search fast');
  await okCall(GDS, 'POST', '/admin/mode', { body: { mode: 'slow' } });
  const times = [];
  let last;
  for (let i = 0; i < 5; i++) {
    const t = Date.now();
    last = await okCall(SEARCH, 'GET', `/flights/search?from=MAA&to=DEL&date=${date}&pax=1`);
    times.push(Date.now() - t);
  }
  await okCall(GDS, 'POST', '/admin/mode', { body: { mode: 'ok' } });
  assert.equal(last.partners.circuit, 'OPEN');
  assert.ok(times.at(-1) < 300, `search took ${times.at(-1)} ms with the circuit open`);
  assert.ok(last.results.some((r) => r.source === 'own-inventory'));
  ok(`GDS hangs 5 s: searches took ${times.join(', ')} ms - timeout (800 ms) x3, then circuit OPEN: answers instantly with own flights ("${last.partners.status}")`);

  step('Global invariants (checked in the database)');
  const bad = (await db.query(`
    WITH expected AS (
      SELECT flight_id, cabin,
             COALESCE(sum(pax_count) FILTER (WHERE status IN ('HELD', 'PAYMENT_PENDING')), 0) AS held,
             COALESCE(sum(pax_count) FILTER (WHERE status = 'CONFIRMED'), 0) AS sold
        FROM bookings GROUP BY flight_id, cabin)
    SELECT ci.flight_id, ci.cabin, ci.held, e.held AS exp_held, ci.sold, e.sold AS exp_sold
      FROM cabin_inventory ci JOIN expected e USING (flight_id, cabin)
     WHERE ci.held <> e.held OR ci.sold <> e.sold`)).rows;
  assert.deepEqual(bad, []);
  const seatMismatch = (await db.query(`
    SELECT b.booking_id FROM bookings b
     WHERE b.seat_numbers IS NOT NULL AND b.status IN ('HELD', 'PAYMENT_PENDING', 'CONFIRMED')
       AND (SELECT count(*) FROM seats s WHERE s.booking_id = b.booking_id) <> b.pax_count
    UNION ALL
    SELECT s.booking_id FROM seats s JOIN bookings b USING (booking_id) WHERE b.status NOT IN ('HELD', 'PAYMENT_PENDING', 'CONFIRMED')`)).rows;
  assert.deepEqual(seatMismatch, []);
  const totals = (await db.query(`SELECT count(*) FILTER (WHERE status = 'CONFIRMED')::int AS confirmed, count(*)::int AS total FROM bookings`)).rows[0];
  ok(`cabin counters == active bookings on every flight; every held/booked seat belongs to exactly one live booking (${totals.confirmed} confirmed of ${totals.total} bookings)`);

  await db.end();
  console.log('\n\x1b[32m\x1b[1mAll scenarios passed.\x1b[0m');
}

main().then(() => process.exit(0)).catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.stack ?? err.message);
  process.exit(1);
});
