-- Booking database: strongly consistent source of truth for inventory, bookings and payments.
-- (Search reads schedules from a replica / read-only role and availability from Redis.)

CREATE TABLE IF NOT EXISTS users (
  user_id     TEXT PRIMARY KEY,
  name        TEXT NOT NULL,
  email       TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS airports (
  code  CHAR(3) PRIMARY KEY,
  city  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS flights (
  flight_id     BIGSERIAL PRIMARY KEY,
  flight_no     TEXT NOT NULL,
  airline       TEXT NOT NULL,
  origin        CHAR(3) NOT NULL REFERENCES airports(code),
  destination   CHAR(3) NOT NULL REFERENCES airports(code),
  departs_at    TIMESTAMPTZ NOT NULL,
  arrives_at    TIMESTAMPTZ NOT NULL,
  aircraft      TEXT NOT NULL,
  layout        JSONB NOT NULL,           -- cabin -> {rows, letters}
  base_fares    JSONB NOT NULL,           -- cabin -> base fare (paise)
  overbook_pct  INT NOT NULL DEFAULT 0,
  high_demand   BOOLEAN NOT NULL DEFAULT false, -- flash sale: holds go through the waiting room
  status        TEXT NOT NULL DEFAULT 'SCHEDULED' CHECK (status IN ('SCHEDULED', 'CANCELLED')),
  UNIQUE (flight_no, departs_at)
);
CREATE INDEX IF NOT EXISTS flights_route ON flights(origin, destination, departs_at);

-- Seat state machine: AVAILABLE -> HELD -> BOOKED (and back to AVAILABLE on expiry/cancel).
-- `version` = optimistic concurrency: UPDATE ... WHERE version = <what I read>.
CREATE TABLE IF NOT EXISTS seats (
  flight_id   BIGINT NOT NULL REFERENCES flights(flight_id),
  seat_no     TEXT NOT NULL,
  ordinal     INT NOT NULL,               -- bit index in the Redis seat bitmap
  cabin       TEXT NOT NULL,
  position    TEXT NOT NULL,
  status      TEXT NOT NULL DEFAULT 'AVAILABLE' CHECK (status IN ('AVAILABLE', 'HELD', 'BOOKED')),
  booking_id  TEXT,
  version     INT NOT NULL DEFAULT 0,
  PRIMARY KEY (flight_id, seat_no),
  CHECK ((status = 'AVAILABLE') = (booking_id IS NULL))
);

-- Per-cabin counters: physical capacity, sell limit (capacity + overbooking), held, sold.
CREATE TABLE IF NOT EXISTS cabin_inventory (
  flight_id   BIGINT NOT NULL REFERENCES flights(flight_id),
  cabin       TEXT NOT NULL,
  capacity    INT NOT NULL,
  sell_limit  INT NOT NULL,
  held        INT NOT NULL DEFAULT 0,
  sold        INT NOT NULL DEFAULT 0,
  PRIMARY KEY (flight_id, cabin),
  CHECK (held >= 0 AND sold >= 0 AND held + sold <= sell_limit)   -- the database itself refuses overselling
);

-- A booking is a saga: HELD -> PAYMENT_PENDING -> CONFIRMED, with compensations
-- (EXPIRED, REFUNDED_FAILED) and CANCELLED after confirmation.
CREATE TABLE IF NOT EXISTS bookings (
  booking_id       TEXT PRIMARY KEY,
  pnr              TEXT UNIQUE,
  user_id          TEXT NOT NULL REFERENCES users(user_id),
  flight_id        BIGINT NOT NULL REFERENCES flights(flight_id),
  cabin            TEXT NOT NULL,
  seat_numbers     TEXT[],                 -- NULL = no seat chosen (assigned at check-in; may be overbooked)
  passengers       JSONB NOT NULL,
  pax_count        INT NOT NULL,
  price_per_pax    BIGINT NOT NULL,
  total_amount     BIGINT NOT NULL,
  currency         CHAR(3) NOT NULL DEFAULT 'INR',
  status           TEXT NOT NULL CHECK (status IN ('HELD', 'PAYMENT_PENDING', 'CONFIRMED', 'EXPIRED', 'CANCELLED', 'REFUNDED_FAILED')),
  hold_expires_at  TIMESTAMPTZ NOT NULL,
  failure_reason   TEXT,
  refund_amount    BIGINT,
  version          INT NOT NULL DEFAULT 0,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS bookings_expiry ON bookings(hold_expires_at) WHERE status IN ('HELD', 'PAYMENT_PENDING');
CREATE INDEX IF NOT EXISTS bookings_user ON bookings(user_id, created_at DESC);

-- Every call to the payment gateway, keyed by OUR idempotency key (retries never double-charge).
CREATE TABLE IF NOT EXISTS payments (
  payment_id       TEXT PRIMARY KEY,
  booking_id       TEXT NOT NULL REFERENCES bookings(booking_id),
  kind             TEXT NOT NULL CHECK (kind IN ('CHARGE', 'REFUND')),
  idempotency_key  TEXT NOT NULL UNIQUE,
  amount           BIGINT NOT NULL,
  method           TEXT,
  status           TEXT NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'UNKNOWN')),
  gateway_ref      TEXT,
  error            TEXT,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS payments_open ON payments(status) WHERE status IN ('PENDING', 'UNKNOWN');

-- Audit trail: every state transition, seat change and payment step.
CREATE TABLE IF NOT EXISTS booking_events (
  id          BIGSERIAL PRIMARY KEY,
  booking_id  TEXT NOT NULL,
  event       TEXT NOT NULL,
  detail      JSONB NOT NULL DEFAULT '{}',
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS booking_events_booking ON booking_events(booking_id, id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
  user_id       TEXT NOT NULL,
  key           TEXT NOT NULL,
  request_hash  TEXT NOT NULL,
  status_code   INT NOT NULL DEFAULT 0,
  response      JSONB NOT NULL DEFAULT '{}',
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, key)
);

-- Transactional outbox -> Redis Stream (notifications, analytics, search-availability updates).
CREATE TABLE IF NOT EXISTS outbox (
  id          BIGSERIAL PRIMARY KEY,
  payload     JSONB NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Search runs with a read-only role (stand-in for a read replica).
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'search_reader') THEN
    CREATE ROLE search_reader LOGIN PASSWORD 'search';
  END IF;
END $$;
GRANT SELECT ON airports, flights, cabin_inventory TO search_reader;
