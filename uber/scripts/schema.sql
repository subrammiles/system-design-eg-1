-- PostgreSQL (strongly consistent, relational): users, drivers, live rides, offers, payments, ratings.
-- (Location is NOT here: hot in Redis, history in Cassandra. Completed trips are archived to Cassandra.)

CREATE TABLE IF NOT EXISTS users (
  user_id              TEXT PRIMARY KEY,
  name                 TEXT NOT NULL,
  role                 TEXT NOT NULL CHECK (role IN ('RIDER', 'DRIVER')),
  rating_avg           NUMERIC(3,2) NOT NULL DEFAULT 5.00,
  rating_count         INT NOT NULL DEFAULT 0,
  payment_token        TEXT,                 -- tokenized card (never raw card data)
  outstanding_balance  BIGINT NOT NULL DEFAULT 0, -- unpaid fares block new ride requests
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS drivers (
  driver_id        TEXT PRIMARY KEY REFERENCES users(user_id),
  vehicle_type     TEXT NOT NULL CHECK (vehicle_type IN ('MINI', 'SEDAN', 'XL')),
  plate            TEXT NOT NULL,
  status           TEXT NOT NULL DEFAULT 'OFFLINE' CHECK (status IN ('OFFLINE', 'AVAILABLE', 'ON_TRIP')),
  offers_received  INT NOT NULL DEFAULT 0,
  offers_accepted  INT NOT NULL DEFAULT 0,
  last_trip_ended  TIMESTAMPTZ,
  version          INT NOT NULL DEFAULT 0
);

-- Live rides (MySQL "Trip DB" in the diagram). Every status change is a conditional UPDATE.
CREATE TABLE IF NOT EXISTS rides (
  ride_id            TEXT PRIMARY KEY,
  rider_id           TEXT NOT NULL REFERENCES users(user_id),
  driver_id          TEXT REFERENCES drivers(driver_id),
  status             TEXT NOT NULL,
  vehicle_type       TEXT NOT NULL,
  pickup_lat         DOUBLE PRECISION NOT NULL, pickup_lon DOUBLE PRECISION NOT NULL,
  drop_lat           DOUBLE PRECISION NOT NULL, drop_lon DOUBLE PRECISION NOT NULL,
  pickup_cell        TEXT NOT NULL,          -- geohash: Kafka partition key -> the dispatcher that owns it
  quoted_fare        BIGINT NOT NULL,
  surge              NUMERIC(4,2) NOT NULL DEFAULT 1,
  est_distance_m     INT NOT NULL,
  est_duration_s     INT NOT NULL,
  pickup_eta_s       INT,
  final_fare         BIGINT,
  fare_basis         TEXT,
  actual_distance_m  INT,
  payment_status     TEXT NOT NULL DEFAULT 'NONE' CHECK (payment_status IN ('NONE', 'PENDING', 'PAID', 'FAILED')),
  dispatch_round     INT NOT NULL DEFAULT 0,
  cancel_reason      TEXT,
  trace_id           TEXT,
  scheduled_for      TIMESTAMPTZ,
  version            INT NOT NULL DEFAULT 0,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  accepted_at        TIMESTAMPTZ, arrived_at TIMESTAMPTZ, started_at TIMESTAMPTZ, completed_at TIMESTAMPTZ,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  archived           BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS rides_rider ON rides(rider_id, created_at DESC);
CREATE INDEX IF NOT EXISTS rides_status ON rides(status, updated_at);
-- A driver can be on at most one active ride (database-enforced).
CREATE UNIQUE INDEX IF NOT EXISTS one_active_ride_per_driver ON rides(driver_id) WHERE status IN ('ACCEPTED', 'ARRIVED', 'IN_PROGRESS');
-- A rider can have at most one open ride request.
CREATE UNIQUE INDEX IF NOT EXISTS one_open_ride_per_rider ON rides(rider_id) WHERE status IN ('REQUESTED', 'DISPATCHING', 'ACCEPTED', 'ARRIVED', 'IN_PROGRESS');

CREATE TABLE IF NOT EXISTS ride_offers (
  ride_id     TEXT NOT NULL REFERENCES rides(ride_id),
  driver_id   TEXT NOT NULL REFERENCES drivers(driver_id),
  round       INT NOT NULL,
  eta_s       INT,
  score       NUMERIC(6,4),
  status      TEXT NOT NULL CHECK (status IN ('OFFERED', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'WITHDRAWN')),
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (ride_id, driver_id)
);

CREATE TABLE IF NOT EXISTS scheduled_rides (
  schedule_id    TEXT PRIMARY KEY,
  rider_id       TEXT NOT NULL REFERENCES users(user_id),
  request        JSONB NOT NULL,
  pickup_at      TIMESTAMPTZ NOT NULL,
  status         TEXT NOT NULL DEFAULT 'SCHEDULED' CHECK (status IN ('SCHEDULED', 'DISPATCHED', 'CANCELLED')),
  ride_id        TEXT
);
CREATE INDEX IF NOT EXISTS scheduled_due ON scheduled_rides(pickup_at) WHERE status = 'SCHEDULED';

CREATE TABLE IF NOT EXISTS payments (
  payment_id       TEXT PRIMARY KEY,
  ride_id          TEXT NOT NULL REFERENCES rides(ride_id),
  rider_id         TEXT NOT NULL,
  idempotency_key  TEXT NOT NULL UNIQUE,
  amount           BIGINT NOT NULL,
  status           TEXT NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'UNKNOWN')),
  gateway_ref      TEXT,
  error            TEXT,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ratings (
  ride_id     TEXT NOT NULL REFERENCES rides(ride_id),
  from_user   TEXT NOT NULL REFERENCES users(user_id),
  to_user     TEXT NOT NULL REFERENCES users(user_id),
  stars       INT NOT NULL CHECK (stars BETWEEN 1 AND 5),
  comment     TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (ride_id, from_user)
);

CREATE TABLE IF NOT EXISTS fraud_flags (
  id          BIGSERIAL PRIMARY KEY,
  kind        TEXT NOT NULL,
  rider_id    TEXT, driver_id TEXT,
  detail      JSONB NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
  id          BIGSERIAL PRIMARY KEY,
  topic       TEXT NOT NULL,
  key         TEXT NOT NULL,
  payload     JSONB NOT NULL,
  trace_id    TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS road_nodes (node_id INT PRIMARY KEY, lat DOUBLE PRECISION NOT NULL, lon DOUBLE PRECISION NOT NULL);
CREATE TABLE IF NOT EXISTS road_edges (
  edge_id INT PRIMARY KEY, from_node INT NOT NULL, to_node INT NOT NULL, length_m INT NOT NULL,
  speed_kmh INT NOT NULL, road_class TEXT NOT NULL, name TEXT NOT NULL);
