// One-shot setup (idempotent):
//   PostgreSQL schema + road network + seed catalog (restaurants, menus, coupons)
//   Elasticsearch index + COLD-PATH bulk load of the whole catalog (hot path = CDC via Kafka afterwards)
//   ClickHouse table for courier pings, Kafka topics
import { randomBytes } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { config } from '../src/shared/config.js';
import { clickhouse, createPg, es, kafka, retry } from '../src/shared/clients.js';
import { CENTER, generateCity } from '../src/shared/cityGen.js';
import { haversine } from '../src/shared/geo.js';
import { INDEX, INDEX_DEFINITION, loadRestaurant, toDocument } from '../src/shared/catalog.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));

// ---------------------------------------------------------------- road network
if ((await pool.query('SELECT count(*)::int AS n FROM road_nodes')).rows[0].n === 0) {
  const city = generateCity(42); // the synthetic Bengaluru grid from the maps project: ETAs + snap-to-road need roads
  await pool.query('INSERT INTO road_nodes SELECT * FROM unnest($1::int[], $2::float8[], $3::float8[])',
    [city.nodes.map((n) => n.node_id), city.nodes.map((n) => n.lat), city.nodes.map((n) => n.lon)]);
  await pool.query('INSERT INTO road_edges SELECT * FROM unnest($1::int[], $2::int[], $3::int[], $4::int[], $5::int[], $6::text[], $7::text[])',
    [city.edges.map((e) => e.edge_id), city.edges.map((e) => e.from_node), city.edges.map((e) => e.to_node), city.edges.map((e) => e.length_m),
      city.edges.map((e) => e.speed_kmh), city.edges.map((e) => e.road_class), city.edges.map((e) => e.name)]);
  console.log(`road network: ${city.nodes.length} intersections, ${city.edges.length} segments`);
}

// ---------------------------------------------------------------- seed catalog
const CATALOG = {
  Pizza: { names: ['Woodfire Pizzeria', 'Slice of Rome', 'Crust & Co'], veg: false, items: [
    ['Margherita Pizza', 'tomato, mozzarella, basil', 29900, true], ['Pepperoni Pizza', 'spicy pepperoni, extra cheese', 39900, false],
    ['Farmhouse Pizza', 'onion, capsicum, mushroom', 34900, true], ['Garlic Bread', 'with cheesy dip', 12900, true]] },
  Burgers: { names: ['Burger Barn', 'Patty Shack', 'Bun Intended'], veg: false, items: [
    ['Classic Chicken Burger', 'crispy chicken, mayo', 19900, false], ['Spicy Cheese Burger', 'jalapeno, double cheese, spicy sauce', 22900, false],
    ['Veggie Burger', 'aloo tikki, lettuce', 14900, true], ['Peri Peri Fries', 'salted, peri peri', 9900, true], ['Coke', '300 ml can', 6000, true]] },
  Biryani: { names: ['Dum Pukht Biryani', 'Biryani Junction', 'Nawab Kitchen'], veg: false, items: [
    ['Chicken Dum Biryani', 'slow-cooked, served with raita', 27900, false], ['Mutton Biryani', 'tender mutton, saffron rice', 34900, false],
    ['Veg Biryani', 'seasonal vegetables', 21900, true], ['Double Ka Meetha', 'bread pudding', 9900, true]] },
  'South Indian': { names: ['Udupi Upahara', 'Dosa Corner', 'Idli Factory'], veg: true, items: [
    ['Masala Dosa', 'crispy dosa, potato palya, chutney', 9900, true], ['Idli Vada', '2 idli, 1 vada, sambar', 7900, true],
    ['Rava Idli', 'with sagu', 8900, true], ['Filter Coffee', 'strong, frothy', 4500, true]] },
  Chinese: { names: ['Wok Express', 'Dragon Bowl'], veg: false, items: [
    ['Hakka Noodles', 'veg, wok tossed', 17900, true], ['Chilli Chicken', 'dry, spicy', 24900, false],
    ['Veg Fried Rice', 'egg-free', 16900, true], ['Gobi Manchurian', 'gravy', 18900, true]] },
  'North Indian': { names: ['Tandoor Tales', 'Dhaba Junction'], veg: false, items: [
    ['Butter Chicken', 'creamy tomato gravy', 32900, false], ['Paneer Tikka', 'char-grilled cottage cheese', 26900, true],
    ['Dal Makhani', 'slow-cooked black lentils', 21900, true], ['Butter Naan', 'tandoor baked', 5900, true]] },
  Desserts: { names: ['Sugar Rush', 'Scoops & Co'], veg: true, items: [
    ['Chocolate Brownie', 'warm, fudgy', 14900, true], ['Gulab Jamun', '2 pieces', 8900, true], ['Ice Cream Sundae', 'three scoops, nuts', 17900, true]] },
};
const AREAS = ['Indiranagar', 'Koramangala', 'Jayanagar', 'MG Road', 'Malleshwaram', 'HSR Layout', 'BTM', 'Basavanagudi', 'Frazer Town', 'Ulsoor', 'Shivajinagar', 'Richmond Town'];
const id = (p) => `${p}_${randomBytes(5).toString('hex')}`;

if ((await pool.query('SELECT count(*)::int AS n FROM restaurants')).rows[0].n === 0) {
  let seed = 7;
  const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const nodes = (await pool.query('SELECT lat, lon FROM road_nodes')).rows
    .filter((n) => haversine(n.lat, n.lon, CENTER.lat, CENTER.lon) < 3500); // the simulated city lives within 3.5 km; corners stay empty (demo)
  const kinds = Object.entries(CATALOG);
  let n = 0;
  for (let i = 0; i < 240; i++) {
    const [cuisine, k] = kinds[i % kinds.length];
    const node = nodes[Math.floor(rand() * nodes.length)];
    const owner = id('own');
    const rid = id('rst');
    const name = `${k.names[Math.floor(rand() * k.names.length)]} (${AREAS[Math.floor(rand() * AREAS.length)]})`;
    await pool.query(`INSERT INTO users (user_id, name, role) VALUES ($1, $2, 'RESTAURANT')`, [owner, `${name} owner`]);
    await pool.query(`INSERT INTO restaurants (restaurant_id, owner_id, name, cuisine, lat, lon, pure_veg, avg_prep_min, rating_avg, rating_count)
                      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
    [rid, owner, name, cuisine, node.lat, node.lon, k.veg, 10 + Math.floor(rand() * 20), (3.6 + rand() * 1.2).toFixed(2), 20 + Math.floor(rand() * 500)]);
    for (const [iname, desc, price, veg] of k.items) {
      await pool.query('INSERT INTO menu_items (item_id, restaurant_id, name, description, price, is_veg) VALUES ($1, $2, $3, $4, $5, $6)',
        [id('itm'), rid, iname, desc, price, veg]);
    }
    n++;
  }
  await pool.query(`INSERT INTO coupons (code, kind, value, max_discount, min_order, new_users_only, per_user_limit) VALUES
      ('WELCOME50', 'PERCENT', 50, 10000, 0, true, 1),
      ('FLAT100', 'FLAT', 10000, NULL, 49900, false, 5),
      ('FREEDEL', 'FREE_DELIVERY', 0, NULL, 19900, false, 3)
    ON CONFLICT DO NOTHING`);
  console.log(`seed catalog: ${n} restaurants, coupons WELCOME50 / FLAT100 / FREEDEL`);
}

// ---------------------------------------------------------------- Elasticsearch (cold path bulk load)
await retry('elasticsearch', () => es('GET', '/_cluster/health?wait_for_status=yellow&timeout=5s'));
if ((await fetch(`${config.esUrl}/${INDEX}`, { method: 'HEAD' })).status === 404) {
  await es('PUT', `/${INDEX}`, INDEX_DEFINITION);
  console.log(`elasticsearch: created ${INDEX}`);
}
const ids = (await pool.query('SELECT restaurant_id, version FROM restaurants')).rows;
for (let i = 0; i < ids.length; i += 100) {
  const lines = [];
  for (const { restaurant_id: rid, version } of ids.slice(i, i + 100)) {
    lines.push(JSON.stringify({ index: { _index: INDEX, _id: rid, version, version_type: 'external_gte' } }));
    lines.push(JSON.stringify(toDocument(await loadRestaurant(pool, rid))));
  }
  const r = await es('POST', '/_bulk?refresh=true', `${lines.join('\n')}\n`, { ndjson: true });
  if (r.errors && r.items.some((x) => x.index.status !== 409 && x.index.error)) throw new Error('bulk load failed');
}
console.log(`elasticsearch: bulk-loaded ${ids.length} restaurants`);
await pool.end();

// ---------------------------------------------------------------- ClickHouse (location analytics sink)
await retry('clickhouse', () => clickhouse('SELECT 1'));
await clickhouse(`CREATE TABLE IF NOT EXISTS courier_pings (
  courier_id String, ts DateTime64(3), lat Float64, lon Float64, snapped_lat Float64, snapped_lon Float64,
  drift_m Float32, road String, delivery_id String, speed_kmh Float32
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(ts) ORDER BY (courier_id, ts) TTL toDateTime(ts) + INTERVAL 90 DAY`);
console.log('clickhouse: courier_pings ready');

// ---------------------------------------------------------------- Kafka
const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const existing = new Set(await admin.listTopics());
const wanted = Object.values(config.topics).filter((t) => !existing.has(t));
if (wanted.length) await admin.createTopics({ topics: wanted.map((topic) => ({ topic, numPartitions: config.partitions, replicationFactor: 1 })), waitForLeaders: true });
console.log(`kafka topics: ${Object.values(config.topics).join(', ')}`);
await admin.disconnect();
