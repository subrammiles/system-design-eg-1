// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure.
//   node scripts/demo.js           (~40 s: waits for two trie rebuilds)
import assert from 'node:assert/strict';
import pg from 'pg';

const SEARCH = process.env.SEARCH_URL ?? 'http://localhost:3401';
const SUGGEST = [process.env.SUGGEST1_URL ?? 'http://localhost:3402', process.env.SUGGEST2_URL ?? 'http://localhost:3403'];
const DB = process.env.DATABASE_URL ?? 'postgres://typeahead:typeahead@localhost:5460/typeahead';
// Letters only (the normalizer keeps letters), unique per run: the demo is re-runnable.
const RUN = Array.from({ length: 6 }, () => String.fromCharCode(97 + Math.floor(Math.random() * 26))).join('');

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function suggest(q, { server = 0, userId, limit } = {}) {
  const u = new URL(`${SUGGEST[server]}/suggest`);
  u.searchParams.set('q', q);
  if (userId) u.searchParams.set('userId', userId);
  if (limit) u.searchParams.set('limit', limit);
  const res = await fetch(u);
  const body = await res.json();
  return { ...body, cache: res.headers.get('cache-control'), list: body.suggestions.map((s) => s.query) };
}
const search = (q, userId) => fetch(`${SEARCH}/search`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ q, userId }) });

async function waitFor(what, fn, ms = 60000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(300);
  }
}
const newVersionOnBoth = (after) => waitFor('both suggest servers on a newer trie', async () => {
  const [a, b] = await Promise.all([0, 1].map((server) => suggest('a', { server })));
  return a.version > after && a.version === b.version ? a.version : null;
});

async function main() {
  const db = new pg.Client({ connectionString: DB });
  await db.connect();
  await waitFor('search-api', async () => (await fetch(`${SEARCH}/health`)).ok);
  for (const s of SUGGEST) await waitFor(`${s}`, async () => (await fetch(`${s}/health`)).ok, 120000);

  step('Every keystroke is answered from an in-memory trie with precomputed top-K');
  for (const q of ['h', 'how', 'how to', 'how to c']) {
    const r = await suggest(q, { limit: 5 });
    assert.ok(r.list.length > 0 && r.list.every((s) => s.startsWith(q)));
    ok(`"${q}" -> ${r.list.join(' | ')}`);
  }
  const both = await Promise.all([0, 1].map((server) => suggest('how to c', { server })));
  assert.deepEqual(both[0].list, both[1].list);
  ok(`suggest-1 and suggest-2 serve the same trie version (${both[0].version})`);

  step('Normalization: what users type is messy');
  assert.deepEqual((await suggest('  HOW   To C')).list, both[0].list);
  ok('"  HOW   To C" gives exactly the same suggestions as "how to c"');
  assert.deepEqual((await suggest('zzqxj')).list, []);
  ok('a prefix nobody searched -> no suggestions');

  step('Ranking with time decay: recent popularity beats an old fad');
  const raw = async (q) => Number((await db.query('SELECT coalesce(sum(count),0) AS n FROM query_counts WHERE query = $1', [q])).rows[0].n);
  const fad = 'how to do the ice bucket challenge'; const steady = 'how to download youtube videos';
  const d = (await suggest('how to d', { limit: 10 })).list;
  assert.ok(await raw(fad) > await raw(steady), 'the fad has more searches in total');
  assert.ok(d.indexOf(steady) >= 0 && (d.indexOf(fad) === -1 || d.indexOf(fad) > d.indexOf(steady)));
  ok(`"${fad}": ${await raw(fad)} searches 4 weeks ago -> rank ${d.indexOf(fad) + 1 || '>10'}`);
  ok(`"${steady}": ${await raw(steady)} searches spread over the month -> rank ${d.indexOf(steady) + 1}`);

  step('Blocklist: popular but never suggested');
  const pirated = 'how to download pirated movies';
  assert.ok(await raw(pirated) > await raw(steady), 'more searched than the #1 suggestion');
  assert.ok(!(await suggest('how to download')).list.includes(pirated));
  ok(`"${pirated}" (${await raw(pirated)} searches) is filtered out at build time`);

  step('Trending: a new query climbs into the suggestions after the next rebuild');
  const trending = `how to cook ${RUN}`;
  const v0 = (await suggest('how to c')).version;
  assert.ok(!(await suggest('how to c', { limit: 10 })).list.includes(trending));
  // Keep hammering both suggest servers during the rebuild: the swap must cause zero errors.
  let errors = 0; let served = 0; let stop = false;
  const load = (async () => { while (!stop) { for (const server of [0, 1]) { try { await suggest('how to', { server }); served++; } catch { errors++; } } } })();
  for (let i = 0; i < 2500; i += 250) await Promise.all(Array.from({ length: 250 }, () => search(trending)));
  ok(`2,500 people search "${trending}" -> query log stream -> aggregator (one DB upsert per batch)`);
  const v1 = await newVersionOnBoth(v0);
  stop = true; await load;
  const c = await suggest('how to c', { limit: 10 });
  assert.equal(c.list[0], trending, c.list.join(' | '));
  ok(`trie rebuilt (v${v0} -> v${v1}); "how to c" now starts with "${trending}"`);
  assert.equal(errors, 0);
  ok(`${served} suggest requests during the rebuild and swap: 0 errors (atomic in-memory swap)`);

  step('Personalization: your own recent searches come first, and are never cached publicly');
  const user = `user-${RUN}`;
  await search('how to change a tire', user);
  const mine = await suggest('how', { userId: user });
  assert.deepEqual(mine.suggestions[0], { query: 'how to change a tire', source: 'personal' });
  assert.equal(mine.cache, 'private, no-store');
  ok(`for ${user}: "how" -> "${mine.list[0]}" (personal), Cache-Control: ${mine.cache}`);
  const anon = await suggest('how');
  assert.equal(anon.cache, 'public, max-age=60');
  assert.ok(anon.suggestions.every((s) => s.source === 'global'));
  ok(`anonymous: global suggestions only, Cache-Control: ${anon.cache} (browser + CDN absorb repeats)`);

  step('Emergency block: takes effect on every server at once, without waiting for a rebuild');
  const r = await fetch(`${SEARCH}/admin/blocklist`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ word: RUN }) });
  assert.equal(r.status, 200);
  await waitFor('blocked on both servers', async () => {
    const lists = await Promise.all([0, 1].map((server) => suggest('how to c', { server, limit: 10 })));
    return lists.every((l) => !l.list.includes(trending));
  }, 5000);
  ok(`blocked "${RUN}" -> "${trending}" gone from both servers immediately (pub/sub + serve-time filter)`);

  step('Latency');
  const prefixes = ['h', 'ho', 'how', 'how t', 'w', 'we', 'wea', 'b', 'be', 'best', 'p', 'py', 'pyt', 'f', 'fl'];
  const times = [];
  for (let i = 0; i < 1000; i += 100) {
    const rs = await Promise.all(Array.from({ length: 100 }, (_, j) => suggest(prefixes[(i + j) % prefixes.length], { server: j % 2 })));
    times.push(...rs.map((x) => x.tookMs));
  }
  times.sort((a, b) => a - b);
  const p50 = times[500]; const p99 = times[990];
  assert.ok(p99 < 5, `server-side p99 ${p99} ms`);
  ok(`1,000 requests: server time p50 ${p50.toFixed(3)} ms, p99 ${p99.toFixed(3)} ms (no database on the read path)`);

  await db.end();
  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
