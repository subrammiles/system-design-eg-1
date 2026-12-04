CREATE TABLE IF NOT EXISTS users (
  id          text PRIMARY KEY,
  name        text NOT NULL,
  email       text,
  phone       text,
  push_token  text,
  tz          text NOT NULL DEFAULT 'UTC',   -- IANA time zone: quiet hours are in the user's local time
  tags        text[] NOT NULL DEFAULT '{}',  -- campaign segments
  quiet_start time,
  quiet_end   time
);
CREATE INDEX IF NOT EXISTS users_tags ON users USING gin (tags);

-- Missing row = enabled. Security notifications ignore this table.
CREATE TABLE IF NOT EXISTS preferences (
  user_id  text NOT NULL REFERENCES users (id),
  channel  text NOT NULL,
  category text NOT NULL,
  enabled  boolean NOT NULL,
  PRIMARY KEY (user_id, channel, category)
);

CREATE TABLE IF NOT EXISTS templates (
  name     text PRIMARY KEY,
  category text NOT NULL CHECK (category IN ('security', 'transactional', 'marketing')),
  channels text[] NOT NULL,
  subject  text NOT NULL,
  body     text NOT NULL
);

-- One row per API call (or per campaign recipient). The unique key IS the idempotency.
CREATE TABLE IF NOT EXISTS requests (
  id              uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  request_hash    text NOT NULL,
  user_id         text NOT NULL,
  template        text NOT NULL,
  campaign_id     uuid,
  created_at      timestamptz NOT NULL DEFAULT now()
);

-- One row per (request, channel): the delivery state machine.
--   queued -> sending -> sent
--   scheduled (quiet hours) -> sending        retrying -> sending        -> failed (= dead-letter queue)
--   skipped (opted out, no address, frequency cap)
CREATE TABLE IF NOT EXISTS deliveries (
  id              uuid PRIMARY KEY,
  request_id      uuid NOT NULL REFERENCES requests (id),
  user_id         text NOT NULL,
  channel         text NOT NULL,
  category        text NOT NULL,
  lane            text NOT NULL,
  address         text,
  subject         text,
  body            text,
  status          text NOT NULL,
  reason          text,
  attempts        int NOT NULL DEFAULT 0,
  provider        text,
  sticky_provider text,   -- after an ambiguous failure (timeout), retry ONLY this provider
  last_error      text,
  deliver_at      timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  sent_at         timestamptz
);
CREATE INDEX IF NOT EXISTS deliveries_request ON deliveries (request_id);
CREATE INDEX IF NOT EXISTS deliveries_status ON deliveries (status, updated_at);

CREATE TABLE IF NOT EXISTS inbox (
  delivery_id uuid PRIMARY KEY,
  user_id     text NOT NULL,
  title       text NOT NULL,
  body        text NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  read_at     timestamptz
);
CREATE INDEX IF NOT EXISTS inbox_user ON inbox (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS campaigns (
  id         uuid PRIMARY KEY,
  template   text NOT NULL,
  tag        text NOT NULL,
  data       jsonb NOT NULL DEFAULT '{}',
  status     text NOT NULL DEFAULT 'fanning-out',
  recipients int NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL DEFAULT now()
);
