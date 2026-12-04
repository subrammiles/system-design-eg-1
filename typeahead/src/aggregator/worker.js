// Aggregator: two jobs.
//
// 1. ROLL UP the query log. Reads the `queries` stream (consumer group, at-least-once), counts
//    each batch in memory, and upserts ONE row per distinct query per day. A popular query
//    searched 10,000 times in a batch costs one database write, not 10,000.
//
// 2. BUILD the trie every BUILD_INTERVAL_MS: time-decayed score per query (SQL), drop blocked and
//    too-rare queries, build the trie with top-K per node, gzip it, store it in Redis as a new
//    VERSION, then flip `trie:current` and publish, so suggest servers swap atomically.
//    A Redis lease makes sure only one aggregator builds, even if several are running.
import { hostname } from 'node:os';
import { gzipSync } from 'node:zlib';
import { config, createPg, createRedis, retry } from '../shared/clients.js';
import { isBlocked } from '../shared/text.js';
import { Trie } from '../shared/trie.js';

const pg = createPg();
const redis = createRedis();
// XREADGROUP ... BLOCK holds its connection for up to a second; on a shared connection every
// SET/PUBLISH of the build would queue behind it. Blocking reads get their own connection.
const streamReader = createRedis();
const ME = `${hostname()}-${process.pid}`;
const MIN_SCORE = 3; // privacy + quality: a query must be searched by several people to be suggested
let ingestedSinceBuild = 0;

await retry('postgres', () => pg.query('SELECT 1'));
try { await redis.xgroup('CREATE', 'queries', 'aggregator', '0', 'MKSTREAM'); } catch (err) { if (!String(err.message).includes('BUSYGROUP')) throw err; }

async function rollUp() {
  for (;;) {
    const res = await streamReader.xreadgroup('GROUP', 'aggregator', ME, 'COUNT', 2000, 'BLOCK', 1000, 'STREAMS', 'queries', '>');
    if (!res) continue;
    const entries = res[0][1];
    const counts = new Map();
    for (const [, fields] of entries) {
      const q = fields[fields.indexOf('q') + 1];
      counts.set(q, (counts.get(q) ?? 0) + 1);
    }
    const qs = [...counts.keys()];
    await pg.query(
      `INSERT INTO query_counts (query, day, count)
       SELECT q, current_date, c FROM unnest($1::text[], $2::bigint[]) AS t(q, c)
       ON CONFLICT (query, day) DO UPDATE SET count = query_counts.count + EXCLUDED.count`,
      [qs, qs.map((q) => counts.get(q))],
    );
    await redis.xack('queries', 'aggregator', ...entries.map(([id]) => id));
    ingestedSinceBuild += entries.length;
  }
}

async function build(reason) {
  const t0 = Date.now();
  const [{ rows }, { rows: blocked }] = await Promise.all([
    pg.query(
      `SELECT query, round(sum(count * power(0.5, (current_date - day) / $1::float))::numeric, 2)::float AS score
       FROM query_counts WHERE day > current_date - $2::int
       GROUP BY query`,
      [config.halfLifeDays, config.windowDays],
    ),
    pg.query('SELECT word FROM blocklist'),
  ]);
  const blocklist = new Set(blocked.map((b) => b.word));
  const trie = new Trie({ k: config.topK, maxPrefixLen: config.maxPrefixLen });
  let kept = 0;
  for (const { query, score } of rows) {
    if (score < MIN_SCORE || isBlocked(query, blocklist)) continue;
    trie.insert(query, score);
    kept++;
  }
  trie.finalize();
  const version = Date.now();
  const blob = gzipSync(trie.serialize({ version, builtAt: new Date(version).toISOString() }));
  // Write the new version first, THEN flip the pointer: readers never see a half-written trie.
  await redis.set(`trie:${version}`, blob, 'EX', 3600);
  await redis.set('trie:current', version);
  await redis.publish('trie:updated', String(version));
  const ms = Date.now() - t0;
  await pg.query('INSERT INTO trie_builds (version, queries, build_ms) VALUES ($1, $2, $3)', [version, kept, ms]);
  console.log(`[aggregator] built trie v${version} (${reason}): ${kept} queries, ${(blob.length / 1024).toFixed(0)} KB gzipped, ${ms} ms`);
}

async function buildLoop() {
  for (;;) {
    // Leader lease: only the holder builds. It expires on its own if this process dies.
    const leader = (await redis.set('aggregator:leader', ME, 'PX', config.buildIntervalMs * 3, 'NX')) === 'OK'
      || (await redis.get('aggregator:leader')) === ME;
    if (leader) {
      await redis.pexpire('aggregator:leader', config.buildIntervalMs * 3);
      const current = await redis.get('trie:current');
      if (!current || !(await redis.exists(`trie:${current}`))) await build('no trie yet');
      else if (ingestedSinceBuild > 0) { ingestedSinceBuild = 0; await build('new searches'); }
    }
    await new Promise((r) => setTimeout(r, config.buildIntervalMs));
  }
}

rollUp().catch((err) => { console.error('[aggregator] roll-up failed', err); process.exit(1); });
buildLoop().catch((err) => { console.error('[aggregator] build failed', err); process.exit(1); });
