// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Requests alternate between the two
// gateways, so every check also proves the limit is SHARED, not per instance.
//   node scripts/demo.js        (~40 s; stops and restarts Redis for the failure test)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomInt } from 'node:crypto';

const GW = [process.env.GATEWAY1 ?? 'http://localhost:3301', process.env.GATEWAY2 ?? 'http://localhost:3302'];
const BACKEND = process.env.BACKEND ?? 'http://localhost:3303';
const ROOT = new URL('..', import.meta.url).pathname;

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const newIp = () => `10.${randomInt(255)}.${randomInt(255)}.${randomInt(1, 255)}`;
let n = 0;

/** One request through gateway 1 or 2 (alternating), as client `ip`. */
async function hit(path, { ip, apiKey, method = 'GET', gw } = {}) {
  const base = GW[gw ?? n++ % 2];
  const res = await fetch(`${base}${path}`, {
    method,
    headers: { 'X-Forwarded-For': ip, ...(apiKey && { 'X-API-Key': apiKey }) },
  });
  await res.arrayBuffer();
  return { status: res.status, h: (k) => res.headers.get(k) };
}
const burst = async (count, path, opts) => Promise.all(Array.from({ length: count }, () => hit(path, opts)));
const allowed = (rs) => rs.filter((r) => r.status === 200).length;

async function waitFor(what, fn, ms = 30000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(250);
  }
}

async function main() {
  for (const g of GW) await waitFor(`${g}/health`, async () => (await fetch(`${g}/health`)).ok);
  await fetch(`${BACKEND}/stats`, { method: 'DELETE' });
  let passedThrough = 0;

  step('Same limit (5 per 2 s), four algorithms, 8 requests each split across BOTH gateways');
  for (const path of ['/api/fixed', '/api/sliding-log', '/api/sliding-counter', '/api/token-bucket']) {
    const rs = [];
    const client = newIp();
    for (let i = 0; i < 8; i++) rs.push(await hit(path, { ip: client }));
    assert.equal(allowed(rs), 5, `${path}: ${allowed(rs)} allowed`);
    passedThrough += 5;
    ok(`${path.padEnd(22)} ${rs.map((r) => (r.status === 200 ? '200' : '429')).join(' ')}`);
  }

  step('Headers tell well-behaved clients how to slow down');
  const ip = newIp();
  const first = await hit('/api/sliding-log', { ip });
  passedThrough++;
  assert.equal(first.h('RateLimit-Limit'), '5');
  assert.equal(first.h('RateLimit-Remaining'), '4');
  assert.equal(first.h('RateLimit-Policy'), '5;w=2');
  ok(`200: RateLimit-Limit=5, RateLimit-Remaining=4, RateLimit-Policy=5;w=2, served by ${first.h('X-Gateway')}`);
  const rest = await burst(5, '/api/sliding-log', { ip });
  passedThrough += allowed(rest);
  const rejected = rest.find((r) => r.status === 429);
  assert.ok(Number(rejected.h('Retry-After')) >= 1);
  ok(`429: Retry-After=${rejected.h('Retry-After')} s (exactly when the oldest request leaves the window)`);

  step('Atomicity: 60 concurrent requests from one client, across both gateways');
  const storm = await burst(60, '/api/sliding-log', { ip: newIp() });
  assert.equal(allowed(storm), 5);
  passedThrough += 5;
  ok('exactly 5 allowed, 55 rejected: the check-and-increment is one Lua script, so no race lets extras through');

  step('Fixed window weakness: a burst straddling the window boundary gets 2x the limit');
  const probe = await hit('/api/fixed', { ip: newIp() });
  passedThrough++;
  const toBoundary = Number(probe.h('X-RateLimit-Reset-Ms'));
  const ipF = newIp(); const ipL = newIp();
  await sleep(toBoundary + 2000 - 150); // ~150 ms before the NEXT boundary (windows are aligned for all clients)
  const before = [...await burst(5, '/api/fixed', { ip: ipF }), ...await burst(5, '/api/sliding-log', { ip: ipL })];
  await sleep(200); // now just past the boundary
  const after = [...await burst(5, '/api/fixed', { ip: ipF }), ...await burst(5, '/api/sliding-log', { ip: ipL })];
  const fixedOk = allowed(before.slice(0, 5)) + allowed(after.slice(0, 5));
  const logOk = allowed(before.slice(5)) + allowed(after.slice(5));
  passedThrough += fixedOk + logOk;
  assert.ok(fixedOk > 5, `fixed window allowed ${fixedOk}`);
  assert.equal(logOk, 5);
  ok(`10 requests within ~350 ms: fixed window allowed ${fixedOk}, sliding log allowed ${logOk}`);

  step('Token bucket: burst, then refill at 2 tokens/s');
  const ipT = newIp();
  const tb = await burst(7, '/api/token-bucket', { ip: ipT });
  assert.equal(allowed(tb), 5);
  passedThrough += 5;
  await sleep(1100);
  const refilled = await burst(3, '/api/token-bucket', { ip: ipT });
  assert.equal(allowed(refilled), 2);
  passedThrough += 2;
  ok('burst of 7 -> 5 allowed; 1.1 s later 2 tokens had refilled -> 2 of 3 allowed');

  step('Pricing tiers by API key (/api/orders)');
  const free = await burst(8, '/api/orders', { ip: newIp(), apiKey: 'key-free-alice' });
  const pro = await burst(40, '/api/orders', { ip: newIp(), apiKey: 'key-pro-acme' });
  assert.equal(allowed(free), 5);
  assert.equal(allowed(pro), 40);
  passedThrough += 45;
  ok('free tier: 5 of 8 allowed; pro tier: 40 of 40 allowed (bucket of 50)');
  const forged = await burst(8, '/api/orders', { ip: '203.0.113.9', apiKey: 'random-key-1' });
  assert.equal(allowed(forged), 5);
  passedThrough += 5;
  ok('unknown API key -> treated as free tier, keyed by IP (inventing keys does not reset the limit)');

  step('Brute-force protection on POST /api/login: 3 per 30 s per IP');
  const attacker = newIp();
  const login = [];
  for (let i = 0; i < 6; i++) login.push(await hit('/api/login', { ip: attacker, method: 'POST' }));
  assert.equal(allowed(login), 3);
  const victim = await hit('/api/login', { ip: newIp(), method: 'POST' });
  assert.equal(victim.status, 200);
  passedThrough += 4;
  ok('attacker IP: 3 of 6 allowed; another IP is unaffected');

  step('Rejected requests never reach the backend');
  const stats = await (await fetch(`${BACKEND}/stats`)).json();
  const backendTotal = Object.values(stats).reduce((a, b) => a + b, 0);
  assert.equal(backendTotal, passedThrough);
  ok(`backend served ${backendTotal} requests = exactly the ${passedThrough} the gateways allowed`);

  step('Hot reload: change a limit once, every gateway applies it');
  const { rules } = await (await fetch(`${GW[0]}/admin/rules`)).json();
  const tighter = rules.map((r) => (r.id === 'fixed' ? { ...r, limit: 2 } : r));
  const put = await fetch(`${GW[0]}/admin/rules`, { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ rules: tighter }) });
  assert.equal(put.status, 200);
  await sleep(1500);
  const viaGw2 = await burst(4, '/api/fixed', { ip: newIp(), gw: 1 });
  assert.equal(allowed(viaGw2), 2);
  ok('PUT /admin/rules on gateway-1 (fixed: 5 -> 2); gateway-2 enforces 2 within a second');
  const bad = await fetch(`${GW[0]}/admin/rules`, { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ rules: [{ id: 'x' }] }) });
  assert.equal(bad.status, 400);
  ok('a malformed rule set is rejected with 400 and never applied');
  await fetch(`${GW[0]}/admin/rules`, { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ rules }) });

  step('Redis goes down: fail open, with local limits (limit / 2 per gateway)');
  execSync('docker compose stop redis', { cwd: ROOT, stdio: 'ignore' });
  try {
    const ipR = newIp();
    const during = await waitFor('local fallback', async () => {
      const r = await burst(12, '/api/sliding-log', { ip: ipR });
      return r.every((x) => x.h('X-RateLimit-Mode') === 'local-fallback') ? r : null;
    });
    assert.ok(allowed(during) >= 1 && allowed(during) <= 5, `${allowed(during)} allowed`);
    ok(`API still up; X-RateLimit-Mode=local-fallback; ${allowed(during)} of 12 allowed (each gateway allows floor(5/2)=2 locally)`);
  } finally {
    execSync('docker compose start redis', { cwd: ROOT, stdio: 'ignore' });
  }
  const back = await waitFor('shared limits back', async () => {
    const r = await hit('/api/sliding-counter', { ip: newIp() });
    return r.h('X-RateLimit-Mode') === 'redis' ? r : null;
  });
  assert.equal(back.status, 200);
  ok('Redis restarted -> gateways switch back to shared limits automatically');

  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  try { execSync('docker compose start redis', { cwd: ROOT, stdio: 'ignore' }); } catch { /* ignore */ }
  process.exit(1);
});
