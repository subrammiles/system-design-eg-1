// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure.
//   API_URL=http://localhost:3000 REDIRECT_URL=http://localhost:8080 node scripts/demo.js
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

const API = process.env.API_URL ?? 'http://localhost:3000';
const REDIRECT = process.env.REDIRECT_URL ?? 'http://localhost:8080';

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function shorten(body, headers = {}) {
  const res = await fetch(`${API}/api/shorten`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: await res.json().catch(() => ({})), headers: res.headers };
}
const visit = (code, headers = {}) => fetch(`${REDIRECT}/${code}`, { redirect: 'manual', headers });
async function waitFor(what, fn, ms = 15000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(250);
  }
}

async function main() {
  await waitFor('url-service /health', async () => (await fetch(`${API}/health`)).ok, 60000);
  await waitFor('redirect-service /health', async () => (await fetch(`${REDIRECT}/health`)).ok, 60000);

  // Unique per run, so the demo is re-runnable against the same stack.
  const run = randomUUID().slice(0, 8);
  const long = `https://www.example.com/products/shoes/${run}/white`;

  step('Create: range-allocated ID -> permuted -> Base62, 7 chars');
  const a = await shorten({ url: long });
  assert.equal(a.status, 201, JSON.stringify(a.body));
  assert.match(a.body.short_code, /^[0-9A-Za-z]{7}$/);
  ok(`${long} -> ${a.body.short_url}`);
  const b = await shorten({ url: `${long}x` });
  assert.notEqual(a.body.short_code, b.body.short_code);
  ok(`consecutive IDs are not enumerable: ${a.body.short_code}, ${b.body.short_code}`);

  step('Dedupe: the same URL after normalization returns the same code (200, not 201)');
  const variant = long.replace('www.example.com', 'WWW.EXAMPLE.COM:443') + '/?utm_source=mail#top';
  const d = await shorten({ url: variant });
  assert.equal(d.status, 200);
  assert.equal(d.body.short_code, a.body.short_code);
  ok(`${variant} -> ${d.body.short_code}`);

  step('Redirect: 302 (never 301, so every click reaches analytics)');
  const r = await visit(a.body.short_code, { 'user-agent': 'Mozilla/5.0 (iPhone) Safari', referer: 'https://news.example/' });
  assert.equal(r.status, 302);
  assert.equal(r.headers.get('location'), long);
  ok(`GET /${a.body.short_code} -> 302 ${r.headers.get('location')}`);
  for (let i = 0; i < 4; i++) await visit(a.body.short_code, { 'user-agent': `bot-${i}` });
  ok('4 more clicks from different user agents');

  step('Unknown code: 404 (negatively cached for 60 s)');
  assert.equal((await visit('zzzzzzz')).status, 404);
  ok('GET /zzzzzzz -> 404');

  step('Custom alias + expiry + Idempotency-Key');
  const alias = `sale-${run}`;
  const idem = { 'Idempotency-Key': `demo-${run}` };
  const c1 = await shorten({ url: `https://shop.example/sale/${run}`, customAlias: alias, expiresInSeconds: 86400 }, idem);
  assert.equal(c1.status, 201, JSON.stringify(c1.body));
  assert.equal(c1.body.short_code, alias);
  const c2 = await shorten({ url: `https://shop.example/sale/${run}`, customAlias: alias, expiresInSeconds: 86400 }, idem);
  assert.equal(c2.status, 201);
  assert.equal(c2.headers.get('idempotent-replay'), 'true');
  ok(`alias ${alias} created; retry with the same Idempotency-Key replayed the stored response`);
  const taken = await shorten({ url: 'https://other.example/', customAlias: alias });
  assert.equal(taken.status, 409);
  ok('same alias for a different URL -> 409 Conflict');

  step('Validation and abuse prevention');
  assert.equal((await shorten({ url: 'not a url' })).status, 400);
  ok('invalid URL -> 400');
  assert.equal((await shorten({ url: `${REDIRECT}/${a.body.short_code}` })).status, 400);
  ok('link pointing back at the shortener (redirect loop) -> 400');
  const bad = await shorten({ url: `https://malware.test/${run}` });
  assert.equal(bad.status, 201, 'safety check is async: create is never slowed down');
  await waitFor('async safety check disables the link', async () => (await visit(bad.body.short_code)).status === 404);
  ok(`blocklisted domain: created (201), then disabled by the async safety check -> 404`);

  step('Analytics: redirect -> Redis Stream -> worker -> DynamoDB counters + HyperLogLog');
  const stats = await waitFor('5 clicks aggregated', async () => {
    const s = await (await fetch(`${API}/api/urls/${a.body.short_code}`)).json();
    return s.clicks >= 5 ? s : null;
  });
  assert.equal(stats.clicks, 5);
  assert.ok(stats.unique_visitors >= 4, `unique visitors ${stats.unique_visitors}`);
  ok(`clicks=${stats.clicks}, unique_visitors≈${stats.unique_visitors} (HyperLogLog)`);
  console.log('    analytics:', JSON.stringify(stats.analytics));

  step('QR code');
  const qr = await fetch(`${API}/api/urls/${a.body.short_code}/qr`);
  assert.equal(qr.headers.get('content-type'), 'image/png');
  const png = Buffer.from(await qr.arrayBuffer());
  assert.equal(png.subarray(1, 4).toString(), 'PNG');
  ok(`PNG, ${png.length} bytes`);

  step('Rate limit: 100 creates / minute / IP, then 429');
  let limited = 0;
  for (let i = 0; i < 110 && !limited; i++) if ((await shorten({ url: `https://rl.example/${run}/${i}` })).status === 429) limited = i + 1;
  assert.ok(limited > 0, 'never rate limited');
  ok(`request #${limited} in this window -> 429 Too Many Requests`);

  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
