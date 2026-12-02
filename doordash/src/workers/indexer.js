// Catalog indexer: the HOT PATH of the CQRS read side (CDC -> Kafka -> projections).
//
//   catalog-changes (key restaurant_id: one restaurant's changes are applied in order)
//     -> re-read the restaurant from PostgreSQL (the source of truth; events only say "changed")
//     -> Elasticsearch: full document, EXTERNAL version = restaurants.version (stale/replayed
//        events are rejected by ES itself, so redelivery and reordering are harmless)
//     -> Redis menu:{id}: WRITE-THROUGH (rebuilt, not deleted, so a popular menu never goes cold ->
//        no thundering herd on every edit)
//     -> catalog:version++  (discovery result caches embed it in their keys = instant invalidation)
// The COLD PATH (scripts/init.js) bulk-loads the whole catalog with the same versioning.
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, es, retry } from '../shared/clients.js';
import { INDEX, indexDocument, loadRestaurant, toDocument, toMenu } from '../shared/catalog.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
await retry('elasticsearch', () => es('GET', `/${INDEX}/_count`));
const stats = { events: 0, indexed: 0, stale_skipped: 0, last_lag_ms: 0 };

// Discovery caches key on catalog:version. Elasticsearch is NEAR-real-time: a document becomes
// searchable only at the next refresh (1 s). Bumping only now would let a search in that window
// cache the OLD result under the NEW version for the whole TTL - so bump again after the refresh.
let lateBump = null;
async function bumpCatalogVersion() {
  await redis.incr('catalog:version');
  if (!lateBump) lateBump = setTimeout(() => { lateBump = null; redis.incr('catalog:version').catch(() => {}); }, 1300);
}

await consume('catalog-indexer', [config.topics.catalog], async (e) => {
  stats.events++;
  const data = await loadRestaurant(pool, e.restaurant_id);
  if (!data) return;
  const version = Number(data.r.version);
  if (await indexDocument(toDocument(data), version)) stats.indexed++;
  else stats.stale_skipped++;
  // Menu cache: only move forward (compare versions atomically).
  await redis.eval(
    `local cur = redis.call('GET', KEYS[1])
     if cur then local v = cjson.decode(cur)['version'] if v and tonumber(v) >= tonumber(ARGV[2]) then return 0 end end
     redis.call('SET', KEYS[1], ARGV[1], 'EX', 3600) return 1`,
    1, `menu:${e.restaurant_id}`, JSON.stringify(toMenu(data)), version);
  await bumpCatalogVersion();
  stats.last_lag_ms = Date.now() - (e.at ?? Date.now());
  await redis.set('stats:cdc_lag_ms', stats.last_lag_ms);
});
setInterval(() => console.log('[indexer]', JSON.stringify(stats)), 30_000).unref();
console.log('[indexer] consuming', config.topics.catalog, '->', INDEX);
