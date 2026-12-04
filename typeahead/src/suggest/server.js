// Suggest server: answers every keystroke from an in-memory trie.
//
//   GET /suggest?q=how%20to%20c&userId=u1&limit=8
//
// Read path: normalize -> walk the trie -> top-K (precomputed) -> remove blocked -> blend in the
// user's own recent searches. No database on the hot path, so p99 stays in single-digit ms.
// New trie versions are loaded in the background and swapped in with one assignment: requests
// in flight finish on the old version, new ones use the new one. No downtime, no locking.
import { gunzipSync } from 'node:zlib';
import express from 'express';
import { config, createPg, createRedis, retry } from '../shared/clients.js';
import { isBlocked, normalize } from '../shared/text.js';
import { TrieSnapshot } from '../shared/trie.js';

const redis = createRedis();
const sub = createRedis(); // a subscribed connection can't run other commands
const pg = createPg();
let trie = null;
let blocklist = new Set();

async function loadTrie(version) {
  const v = version ?? (await redis.get('trie:current'));
  if (!v || (trie && String(trie.version) === String(v))) return;
  const blob = await redis.getBuffer(`trie:${v}`);
  if (!blob) throw new Error(`trie v${v} not found`);
  const next = new TrieSnapshot(gunzipSync(blob).toString());
  if (trie && next.version < trie.version) return; // never go back to an older build
  trie = next; // the atomic swap
  console.log(`[${config.instance}] now serving trie v${trie.version} (${trie.size} queries)`);
}

async function loadBlocklist() {
  const { rows } = await pg.query('SELECT word FROM blocklist');
  blocklist = new Set(rows.map((r) => r.word));
}

await retry('first trie build', () => loadTrie(), 120);
await loadBlocklist();
sub.on('message', (channel, msg) => {
  if (channel === 'trie:updated') loadTrie(msg).catch((err) => console.error('[suggest] load failed', err.message));
  if (channel === 'blocklist:updated') { blocklist.add(msg); loadBlocklist().catch(() => {}); }
});
await sub.subscribe('trie:updated', 'blocklist:updated');
// Safety net if a pub/sub message is missed (pub/sub is fire-and-forget).
setInterval(() => loadTrie().catch(() => {}), 30_000).unref();

const app = express();
app.disable('x-powered-by');
app.get('/health', (_req, res) => res.json({ status: 'ok', instance: config.instance, version: trie.version, queries: trie.size }));

app.get('/suggest', async (req, res) => {
  const t0 = process.hrtime.bigint();
  const prefix = normalize(req.query.q).slice(0, config.maxPrefixLen);
  const limit = Math.min(Number(req.query.limit) || 8, config.topK);
  const userId = req.query.userId;
  const current = trie; // keep one version for the whole request
  const out = [];
  if (prefix) {
    if (userId) {
      // Personalization: the user's own recent searches that match, first (at most 3).
      const recent = await redis.lrange(`recent:${userId}`, 0, 19);
      for (const q of recent.filter((r) => r.startsWith(prefix) && !isBlocked(r, blocklist)).slice(0, 3)) out.push({ query: q, source: 'personal' });
    }
    for (const s of current.suggest(prefix)) {
      if (out.length >= limit) break;
      if (isBlocked(s.query, blocklist) || out.some((o) => o.query === s.query)) continue;
      out.push({ query: s.query, source: 'global', score: s.score });
    }
  }
  // Global suggestions are the same for everyone: cacheable by browsers and the CDN for a minute.
  // Personalized ones must never be cached by a shared cache.
  res.set('Cache-Control', userId ? 'private, no-store' : 'public, max-age=60');
  res.set('X-Trie-Version', String(current.version));
  res.json({
    prefix, suggestions: out.slice(0, limit), version: current.version, servedBy: config.instance,
    tookMs: Number(process.hrtime.bigint() - t0) / 1e6,
  });
});

app.listen(config.port, () => console.log(`[${config.instance}] listening on :${config.port}`));
