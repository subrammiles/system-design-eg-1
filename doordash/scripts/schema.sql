-- Write side (source of truth, ACID). Read models (Elasticsearch, Redis) are projections of it.
CREATE TABLE IF NOT EXISTS users (
  user_id        TEXT PRIMARY KEY,
  name           TEXT NOT NULL,
  role           TEXT NOT NULL CHECK (role IN ('CONSUMER', 'RESTAURANT', 'COURIER')),
  payment_token  TEXT,
  is_premium     BOOLEAN NOT NULL DEFAULT false,
  reward_points  INT NOT NULL DEFAULT 0,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS restaurants (
  restaurant_id  TEXT PRIMARY KEY,
  owner_id       TEXT NOT NULL REFERENCES users,
  name           TEXT NOT NULL,
  cuisine        TEXT NOT NULL,
  description    TEXT NOT NULL DEFAULT '',
  lat            DOUBLE PRECISION NOT NULL,
  lon            DOUBLE PRECISION NOT NULL,
  pure_veg       BOOLEAN NOT NULL DEFAULT false,
  is_open        BOOLEAN NOT NULL DEFAULT true,
  avg_prep_min   INT NOT NULL DEFAULT 15,
  rating_avg     NUMERIC(3,2) NOT NULL DEFAULT 4.20,
  rating_count   INT NOT NULL DEFAULT 0,
  version        BIGINT NOT NULL DEFAULT 1,       -- bumped on every change: Elasticsearch external version
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS restaurants_owner ON restaurants (owner_id);

CREATE TABLE IF NOT EXISTS menu_items (
  item_id        TEXT PRIMARY KEY,
  restaurant_id  TEXT NOT NULL REFERENCES restaurants,
  name           TEXT NOT NULL,
  description    TEXT NOT NULL DEFAULT '',
  category       TEXT NOT NULL DEFAULT 'Mains',
  price          BIGINT NOT NULL CHECK (price > 0),   -- paise
  is_veg         BOOLEAN NOT NULL DEFAULT false,
  available      BOOLEAN NOT NULL DEFAULT true,       -- "sold out" toggle
  stock          INT CHECK (stock >= 0),              -- NULL = not tracked; else decremented atomically per order
  image_url      TEXT
);
CREATE INDEX IF NOT EXISTS menu_items_restaurant ON menu_items (restaurant_id);

CREATE TABLE IF NOT EXISTS couriers (
  courier_id     TEXT PRIMARY KEY REFERENCES users,
  vehicle        TEXT NOT NULL CHECK (vehicle IN ('BIKE', 'SCOOTER', 'CAR')),
  status         TEXT NOT NULL DEFAULT 'OFFLINE' CHECK (status IN ('OFFLINE', 'AVAILABLE', 'BUSY')),
  rating_avg     NUMERIC(3,2) NOT NULL DEFAULT 4.80,
  rating_count   INT NOT NULL DEFAULT 0,
  deliveries     INT NOT NULL DEFAULT 0,
  version        BIGINT NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS coupons (
  code           TEXT PRIMARY KEY,
  kind           TEXT NOT NULL CHECK (kind IN ('PERCENT', 'FLAT', 'FREE_DELIVERY')),
  value          BIGINT NOT NULL DEFAULT 0,
  max_discount   BIGINT,
  min_order      BIGINT NOT NULL DEFAULT 0,
  restaurant_id  TEXT REFERENCES restaurants,
  new_users_only BOOLEAN NOT NULL DEFAULT false,
  valid_from     TIMESTAMPTZ,
  valid_to       TIMESTAMPTZ,
  per_user_limit INT NOT NULL DEFAULT 1,
  total_limit    INT,
  used_count     INT NOT NULL DEFAULT 0,
  CHECK (total_limit IS NULL OR used_count <= total_limit)   -- the database refuses over-redemption
);
CREATE TABLE IF NOT EXISTS coupon_redemptions (
  order_id       TEXT PRIMARY KEY,
  code           TEXT NOT NULL REFERENCES coupons,
  user_id        TEXT NOT NULL,
  status         TEXT NOT NULL CHECK (status IN ('RESERVED', 'USED', 'RELEASED'))
);
CREATE INDEX IF NOT EXISTS coupon_redemptions_user ON coupon_redemptions (code, user_id);

CREATE TABLE IF NOT EXISTS orders (
  order_id       TEXT PRIMARY KEY,
  consumer_id    TEXT NOT NULL REFERENCES users,
  restaurant_id  TEXT NOT NULL REFERENCES restaurants,
  courier_id     TEXT,
  delivery_id    TEXT,
  items          JSONB NOT NULL,          -- snapshot: names and prices as charged
  status         TEXT NOT NULL,
  status_before_cancel TEXT,
  subtotal       BIGINT NOT NULL, discount BIGINT NOT NULL, delivery_fee BIGINT NOT NULL, surge_fee BIGINT NOT NULL,
  small_order_fee BIGINT NOT NULL, tax BIGINT NOT NULL, total BIGINT NOT NULL, surge NUMERIC(4,2) NOT NULL DEFAULT 1,
  coupon_code    TEXT,
  drop_lat       DOUBLE PRECISION NOT NULL,
  drop_lon       DOUBLE PRECISION NOT NULL,
  distance_m     INT NOT NULL,
  prep_minutes   NUMERIC(5,2),
  ready_at       TIMESTAMPTZ,             -- promised by the restaurant on accept
  payment_status TEXT NOT NULL DEFAULT 'PENDING',   -- PENDING | PAID | FAILED | UNKNOWN
  charge_ref     TEXT,
  refund_amount  BIGINT,
  refund_status  TEXT,                    -- NULL | REFUNDED | FAILED (support ticket raised)
  cancel_reason  TEXT,
  reward_points  INT NOT NULL DEFAULT 0,
  trace_id       TEXT,
  version        BIGINT NOT NULL DEFAULT 1,       -- optimistic locking
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_consumer ON orders (consumer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS orders_restaurant_status ON orders (restaurant_id, status);

CREATE TABLE IF NOT EXISTS order_history (
  order_id TEXT NOT NULL, status TEXT NOT NULL, actor TEXT NOT NULL, detail JSONB, at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS order_history_order ON order_history (order_id, at);

-- Just-in-time dispatch queue: an accepted order waits here until ready_at - courier lead time.
CREATE TABLE IF NOT EXISTS dispatch_queue (
  order_id   TEXT PRIMARY KEY,
  due_at     TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS dispatch_queue_due ON dispatch_queue (due_at);

-- A delivery = one courier trip: 1 order, or a batch of orders from the same restaurant.
CREATE TABLE IF NOT EXISTS deliveries (
  delivery_id    TEXT PRIMARY KEY,
  restaurant_id  TEXT NOT NULL,
  order_ids      TEXT[] NOT NULL,
  zone           TEXT NOT NULL,            -- H3 res-6 cell: dispatch shard
  courier_id     TEXT,
  status         TEXT NOT NULL CHECK (status IN ('MATCHING', 'ASSIGNED', 'PICKED_UP', 'DONE', 'CANCELLED')),
  round          INT NOT NULL DEFAULT 0,
  trace_id       TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS one_trip_per_courier ON deliveries (courier_id) WHERE status IN ('ASSIGNED', 'PICKED_UP');
CREATE INDEX IF NOT EXISTS deliveries_matching ON deliveries (status, updated_at) WHERE status = 'MATCHING';

CREATE TABLE IF NOT EXISTS delivery_offers (
  delivery_id TEXT NOT NULL, courier_id TEXT NOT NULL, round INT NOT NULL, eta_s INT, score NUMERIC(6,4),
  status TEXT NOT NULL CHECK (status IN ('OFFERED', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'WITHDRAWN')),
  PRIMARY KEY (delivery_id, courier_id)
);

CREATE TABLE IF NOT EXISTS payments (
  payment_id      TEXT PRIMARY KEY,
  order_id        TEXT NOT NULL,
  kind            TEXT NOT NULL CHECK (kind IN ('CHARGE', 'REFUND')),
  idempotency_key TEXT NOT NULL UNIQUE,
  amount          BIGINT NOT NULL,
  status          TEXT NOT NULL,      -- PENDING | SUCCEEDED | FAILED | UNKNOWN
  gateway_ref     TEXT,
  error           TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS reward_ledger (
  id BIGSERIAL PRIMARY KEY, user_id TEXT NOT NULL, order_id TEXT NOT NULL, points INT NOT NULL, reason TEXT NOT NULL,
  UNIQUE (order_id, reason)           -- each saga step applies at most once
);

CREATE TABLE IF NOT EXISTS reviews (
  order_id TEXT NOT NULL, target_type TEXT NOT NULL CHECK (target_type IN ('RESTAURANT', 'COURIER')), target_id TEXT NOT NULL,
  from_user TEXT NOT NULL, stars INT NOT NULL CHECK (stars BETWEEN 1 AND 5), comment TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (order_id, target_type)
);

CREATE TABLE IF NOT EXISTS support_tickets (
  id BIGSERIAL PRIMARY KEY, order_id TEXT NOT NULL, kind TEXT NOT NULL, detail JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (order_id, kind)
);

CREATE TABLE IF NOT EXISTS notifications (   -- push notification log (APNs/FCM stand-in)
  id BIGSERIAL PRIMARY KEY, user_id TEXT NOT NULL, kind TEXT NOT NULL, title TEXT NOT NULL, body TEXT, channel TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS notifications_user ON notifications (user_id, id DESC);

CREATE TABLE IF NOT EXISTS outbox (
  id BIGSERIAL PRIMARY KEY, topic TEXT NOT NULL, key TEXT NOT NULL, payload JSONB NOT NULL, trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Wake the relay immediately instead of polling.
CREATE OR REPLACE FUNCTION outbox_notify() RETURNS trigger AS $$ BEGIN PERFORM pg_notify('outbox', ''); RETURN NULL; END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS outbox_notify ON outbox;
CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();

CREATE TABLE IF NOT EXISTS road_nodes (node_id INT PRIMARY KEY, lat DOUBLE PRECISION NOT NULL, lon DOUBLE PRECISION NOT NULL);
CREATE TABLE IF NOT EXISTS road_edges (
  edge_id INT PRIMARY KEY, from_node INT NOT NULL, to_node INT NOT NULL, length_m INT NOT NULL,
  speed_kmh INT NOT NULL, road_class TEXT NOT NULL, name TEXT NOT NULL);
