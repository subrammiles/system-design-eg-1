// Schema + load the generated city (idempotent: skips if already loaded).
//   road_nodes / road_edges   the road graph (source for the in-memory graphs of routing, traffic, tiles)
//   places                    points of interest with a geohash column (prefix-searchable B-tree)
import { createPg, retry } from '../src/shared/clients.js';
import { generateCity } from '../src/shared/cityGen.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(`
  CREATE TABLE IF NOT EXISTS road_nodes (node_id INT PRIMARY KEY, lat DOUBLE PRECISION NOT NULL, lon DOUBLE PRECISION NOT NULL);
  CREATE TABLE IF NOT EXISTS road_edges (
    edge_id INT PRIMARY KEY, from_node INT NOT NULL REFERENCES road_nodes, to_node INT NOT NULL REFERENCES road_nodes,
    length_m INT NOT NULL, speed_kmh INT NOT NULL, road_class TEXT NOT NULL, name TEXT NOT NULL);
  CREATE INDEX IF NOT EXISTS road_edges_from ON road_edges(from_node);
  CREATE TABLE IF NOT EXISTS places (
    place_id INT PRIMARY KEY, name TEXT NOT NULL, category TEXT NOT NULL,
    lat DOUBLE PRECISION NOT NULL, lon DOUBLE PRECISION NOT NULL, rating NUMERIC(2,1) NOT NULL,
    geohash TEXT NOT NULL);
  -- text_pattern_ops: lets  geohash LIKE 'tdr1v%'  use the B-tree (prefix = spatial cell)
  CREATE INDEX IF NOT EXISTS places_geohash ON places (geohash text_pattern_ops);
  CREATE INDEX IF NOT EXISTS places_category ON places (category);
`);

if ((await pool.query('SELECT count(*)::int AS n FROM road_nodes')).rows[0].n === 0) {
  const city = generateCity(42);
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    await c.query('INSERT INTO road_nodes SELECT * FROM unnest($1::int[], $2::float8[], $3::float8[])',
      [city.nodes.map((n) => n.node_id), city.nodes.map((n) => n.lat), city.nodes.map((n) => n.lon)]);
    await c.query('INSERT INTO road_edges SELECT * FROM unnest($1::int[], $2::int[], $3::int[], $4::int[], $5::int[], $6::text[], $7::text[])',
      [city.edges.map((e) => e.edge_id), city.edges.map((e) => e.from_node), city.edges.map((e) => e.to_node), city.edges.map((e) => e.length_m),
        city.edges.map((e) => e.speed_kmh), city.edges.map((e) => e.road_class), city.edges.map((e) => e.name)]);
    const p = city.places;
    await c.query('INSERT INTO places SELECT * FROM unnest($1::int[], $2::text[], $3::text[], $4::float8[], $5::float8[], $6::numeric[], $7::text[])',
      [p.map((x) => x.place_id), p.map((x) => x.name), p.map((x) => x.category), p.map((x) => x.lat), p.map((x) => x.lon), p.map((x) => x.rating), p.map((x) => x.geohash)]);
    await c.query('COMMIT');
    console.log(`city loaded: ${city.nodes.length} intersections, ${city.edges.length} directed road segments, ${p.length} places (dropped ${city.removedNodes} unreachable nodes)`);
  } catch (err) {
    await c.query('ROLLBACK');
    throw err;
  } finally {
    c.release();
  }
} else {
  console.log('city already loaded');
}
await pool.end();
