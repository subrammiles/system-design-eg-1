// One-shot setup (idempotent): PostgreSQL schema + road network, Cassandra tables, Kafka topics.
import { readFile } from 'node:fs/promises';
import cassandra from 'cassandra-driver';
import { config } from '../src/shared/config.js';
import { createPg, kafka, retry } from '../src/shared/clients.js';
import { generateCity } from '../src/shared/cityGen.js';

// ---- PostgreSQL ----
const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
if ((await pool.query('SELECT count(*)::int AS n FROM road_nodes')).rows[0].n === 0) {
  const city = generateCity(42); // same synthetic Bengaluru grid as the maps project (ETAs need a road network)
  await pool.query('INSERT INTO road_nodes SELECT * FROM unnest($1::int[], $2::float8[], $3::float8[])',
    [city.nodes.map((n) => n.node_id), city.nodes.map((n) => n.lat), city.nodes.map((n) => n.lon)]);
  await pool.query('INSERT INTO road_edges SELECT * FROM unnest($1::int[], $2::int[], $3::int[], $4::int[], $5::int[], $6::text[], $7::text[])',
    [city.edges.map((e) => e.edge_id), city.edges.map((e) => e.from_node), city.edges.map((e) => e.to_node), city.edges.map((e) => e.length_m),
      city.edges.map((e) => e.speed_kmh), city.edges.map((e) => e.road_class), city.edges.map((e) => e.name)]);
  console.log(`road network: ${city.nodes.length} intersections, ${city.edges.length} segments`);
}
await pool.end();

// ---- Cassandra (cold path: high-volume, append-only, query by partition) ----
const cass = new cassandra.Client({ contactPoints: config.cassandra.contactPoints, localDataCenter: 'datacenter1' });
await retry('cassandra', () => cass.connect());
for (const cql of [
  `CREATE KEYSPACE IF NOT EXISTS uber WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`,
  // GPS history per driver per day (bounded partitions), newest first, kept 90 days.
  `CREATE TABLE IF NOT EXISTS uber.location_history (driver_id text, day text, ts timestamp, lat double, lon double, ride_id text,
     PRIMARY KEY ((driver_id, day), ts)) WITH CLUSTERING ORDER BY (ts DESC) AND default_time_to_live = 7776000`,
  // The exact path of each trip (billing disputes, audits).
  `CREATE TABLE IF NOT EXISTS uber.trip_points (ride_id text, ts timestamp, lat double, lon double,
     PRIMARY KEY ((ride_id), ts))`,
  // Completed trips, moved here from PostgreSQL by the trip archiver; one table per query pattern.
  `CREATE TABLE IF NOT EXISTS uber.trips_by_rider (rider_id text, completed_at timestamp, ride_id text, trip text,
     PRIMARY KEY ((rider_id), completed_at, ride_id)) WITH CLUSTERING ORDER BY (completed_at DESC, ride_id ASC)`,
  `CREATE TABLE IF NOT EXISTS uber.trips_by_driver (driver_id text, completed_at timestamp, ride_id text, trip text,
     PRIMARY KEY ((driver_id), completed_at, ride_id)) WITH CLUSTERING ORDER BY (completed_at DESC, ride_id ASC)`,
]) await cass.execute(cql);
await cass.shutdown();
console.log('cassandra ready');

// ---- Kafka ----
const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const existing = await admin.listTopics();
const want = Object.values(config.topics).filter((t) => !existing.includes(t));
if (want.length) await admin.createTopics({ topics: want.map((topic) => ({ topic, numPartitions: config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka topics: ${Object.values(config.topics).join(', ')}`);
