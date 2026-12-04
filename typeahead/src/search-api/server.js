// Search API: records every search (the input of the whole typeahead pipeline).
//
//   POST /search            { q, userId? }   -> logged to the `queries` stream (+ user's recent searches)
//   POST /admin/blocklist   { word }         -> blocked everywhere at once, before the next trie build
import express from 'express';
import { config, createPg, createRedis } from '../shared/clients.js';
import { normalizeQuery } from '../shared/text.js';

const redis = createRedis();
const pg = createPg();
const app = express();
app.use(express.json());

app.get('/health', (_req, res) => res.json({ status: 'ok' }));

app.post('/search', async (req, res) => {
  const q = normalizeQuery(req.body?.q);
  if (!q) return res.status(400).json({ error: 'q is required' });
  // Fire into the log; the search itself must not wait for analytics. MAXLEN caps memory.
  await redis.xadd('queries', 'MAXLEN', '~', 1_000_000, '*', 'q', q, 'ts', Date.now());
  const userId = req.body?.userId;
  if (userId) {
    const key = `recent:${userId}`;
    await redis.multi().lrem(key, 0, q).lpush(key, q).ltrim(key, 0, 19).expire(key, 30 * 86400).exec();
  }
  res.json({ query: q, results: [`Top result for "${q}"`] });
});

app.post('/admin/blocklist', async (req, res) => {
  const word = normalizeQuery(req.body?.word);
  if (!word || word.includes(' ')) return res.status(400).json({ error: 'one word required' });
  await pg.query('INSERT INTO blocklist (word) VALUES ($1) ON CONFLICT DO NOTHING', [word]);
  await redis.publish('blocklist:updated', word);
  res.json({ blocked: word });
});

app.listen(config.port, () => console.log(`[search-api] listening on :${config.port}`));
