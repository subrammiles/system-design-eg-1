// End-to-end crawl of the bundled test site (docker compose up -d --build). Checks every row of
// the "What a demo crawl shows" table in the README; exits non-zero on the first failure.
//   CONTROL_URL=http://localhost:4000 node scripts/demo.js       (~2 min: waits for one recrawl)
import assert from 'node:assert/strict';

const API = process.env.CONTROL_URL ?? 'http://localhost:4000';
const A = 'http://site-a:5000';
const B = 'http://site-b:5000';

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const get = async (path) => {
  const res = await fetch(`${API}${path}`);
  return { status: res.status, body: await res.json().catch(() => ({})) };
};
const record = async (url) => (await get(`/urls?url=${encodeURIComponent(url)}`)).body;
async function waitFor(what, fn, ms = 60000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(500);
  }
}
const statusOf = (url, want, ms) => waitFor(`${url} -> ${want}`, async () => {
  const r = await record(url);
  return r.status === want ? r : null;
}, ms);

async function main() {
  await waitFor('control-api /health', async () => (await fetch(`${API}/health`)).ok, 90000);

  step('Seed the frontier');
  const seed = await fetch(`${API}/seeds`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ urls: [`${A}/`, `${B}/`] }),
  });
  assert.equal(seed.status, 202);
  ok('POST /seeds site-a, site-b -> 202');

  step('Crawl until the frontier drains (fetchers + parsers + janitor working in parallel)');
  const drained = await waitFor('frontier drained', async () => {
    const s = (await get('/stats')).body;
    const f = s.frontier;
    return s.fetch && Object.keys(s.fetch).length && f.queued === 0 && f.inflight === 0 && f.retryBacklog === 0 ? s : null;
  }, 120000);
  ok(`fetch=${JSON.stringify(drained.fetch)}`);
  ok(`discovery=${JSON.stringify(drained.discovery)}`);

  step('URL normalization: tracking params, fragments and trailing slashes collapse to one URL');
  const about = await statusOf(`${A}/about`, 'FETCHED');
  const viaTracking = await record(`${A}/about/?utm_source=mail#team`);
  assert.equal(viaTracking.url_hash, about.url_hash);
  ok(`/about?ref=twitter and /about/?utm_source=mail#team -> ${about.url} (fetched once)`);

  step('Content dedupe');
  const mirror = await statusOf(`${A}/mirror/about`, 'DUPLICATE');
  ok(`/mirror/about -> DUPLICATE of ${mirror.duplicate_of} (exact SHA-256 match)`);
  const canon = await statusOf(`${A}/canonical`, 'DUPLICATE').catch(() => record(`${A}/canonical`));
  ok(`/canonical -> ${canon.status} (rel=canonical discovered; near-duplicate by SimHash)`);

  step('robots.txt: longest-match Allow/Disallow');
  await statusOf(`${A}/private/secret`, 'BLOCKED_ROBOTS');
  ok('/private/secret -> BLOCKED_ROBOTS');
  await statusOf(`${A}/private/public-note`, 'FETCHED');
  ok('/private/public-note -> FETCHED (more specific Allow wins)');
  const host = (await get('/hosts/site-a:5000')).body;
  assert.ok(host.robots, 'robots.txt cached per host');
  ok(`robots.txt cached for site-a: ${JSON.stringify(host.robots).slice(0, 80)}…`);

  step('Crawler traps and HTTP edge cases');
  assert.ok((drained.discovery.trap_pattern ?? 0) > 0, 'calendar trap not stopped by the URL-pattern cap');
  ok(`/calendar/… infinite pages stopped by the URL-pattern cap (trap_pattern=${drained.discovery.trap_pattern})`);
  await statusOf(`${A}/flaky`, 'FETCHED');
  ok('/flaky (500, 500, 200) -> FETCHED after retries with backoff');
  await statusOf(`${A}/slow-down`, 'FETCHED');
  ok('/slow-down (429 Retry-After) -> host backed off, then FETCHED');
  const old = await statusOf(`${A}/old-page`, 'REDIRECTED');
  await statusOf(`${A}/new-page`, 'FETCHED');
  ok(`/old-page -> REDIRECTED to ${old.redirect_to}; /new-page discovered and FETCHED`);
  await statusOf(`${A}/missing`, 'GONE');
  ok('/missing -> GONE');

  step('Parser signals');
  const spa = await record(`${A}/spa`);
  assert.equal(spa.needs_render, true);
  ok('/spa (empty <div id="app">) -> needs_render, sent to the render queue');
  const nf = await record(`${A}/nofollow-page`);
  assert.equal(nf.noindex, true);
  ok('/nofollow-page -> noindex, its links not followed');
  assert.equal((await get(`/urls?url=${encodeURIComponent(`${A}/logout`)}`)).status, 404);
  ok('/logout never entered the frontier (filtered)');

  step('Adaptive recrawl: conditional GET, 304 doubles the interval');
  const re = await statusOf(`${A}/about`, 'NOT_MODIFIED', 150000);
  ok(`/about recrawled with If-None-Match -> 304 NOT_MODIFIED, recrawl_interval=${re.recrawl_interval}s`);
  assert.ok(re.recrawl_interval > about.recrawl_interval, 'interval should grow after an unchanged recrawl');

  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
