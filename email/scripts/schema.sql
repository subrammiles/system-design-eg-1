-- One database per mail provider.
--
--   messages    IMMUTABLE message store: one row per message, however many recipients
--   mailbox     MUTABLE per-user index: (user, message) -> thread, labels, read/starred  (tiny rows)
--   blobs       content-addressed objects in S3 (raw MIME, attachments): stored once, by SHA-256
--   deliveries  outbound store-and-forward queue: one row per remote recipient, retried with backoff

CREATE TABLE IF NOT EXISTS users (
  user_id      BIGSERIAL PRIMARY KEY,
  address      TEXT NOT NULL UNIQUE,                 -- alice@alpha.test
  name         TEXT NOT NULL,
  quota_bytes  BIGINT NOT NULL,
  used_bytes   BIGINT NOT NULL DEFAULT 0,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS messages (
  message_pk       BIGSERIAL PRIMARY KEY,
  message_id       TEXT NOT NULL UNIQUE,               -- RFC 5322 Message-ID: dedupe key
  from_address     TEXT NOT NULL,
  from_name        TEXT,
  to_addresses     TEXT[] NOT NULL DEFAULT '{}',
  cc_addresses     TEXT[] NOT NULL DEFAULT '{}',
  subject          TEXT NOT NULL DEFAULT '',
  snippet          TEXT NOT NULL DEFAULT '',
  body_text        TEXT NOT NULL DEFAULT '',
  body_html        TEXT,
  in_reply_to      TEXT,
  references_ids   TEXT[] NOT NULL DEFAULT '{}',
  raw_key          TEXT NOT NULL,                      -- S3 key of the raw (signed) MIME
  size_bytes       BIGINT NOT NULL,
  has_attachments  BOOLEAN NOT NULL DEFAULT false,
  auth_results     JSONB,                              -- spf / dkim / dmarc for received mail
  spam_score       INT NOT NULL DEFAULT 0,
  spam_reasons     TEXT[] NOT NULL DEFAULT '{}',
  sent_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  search_vector    TSVECTOR,                           -- filled asynchronously by the indexer
  indexed_at       TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS messages_search ON messages USING GIN (search_vector);

CREATE TABLE IF NOT EXISTS blobs (
  sha256       TEXT PRIMARY KEY,
  s3_key       TEXT NOT NULL,
  size_bytes   BIGINT NOT NULL,
  ref_count    INT NOT NULL DEFAULT 0,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS attachments (
  attachment_id  BIGSERIAL PRIMARY KEY,
  message_pk     BIGINT NOT NULL REFERENCES messages(message_pk),
  filename       TEXT NOT NULL,
  content_type   TEXT NOT NULL,
  size_bytes     BIGINT NOT NULL,
  sha256         TEXT NOT NULL REFERENCES blobs(sha256)
);
CREATE INDEX IF NOT EXISTS attachments_message ON attachments(message_pk);

-- Uploaded-but-not-yet-sent attachments (client uploads first, then references them in send).
CREATE TABLE IF NOT EXISTS uploads (
  upload_id     TEXT PRIMARY KEY,
  user_id       BIGINT NOT NULL REFERENCES users(user_id),
  filename      TEXT NOT NULL,
  content_type  TEXT NOT NULL,
  sha256        TEXT NOT NULL REFERENCES blobs(sha256),
  size_bytes    BIGINT NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS threads (
  thread_id        BIGSERIAL PRIMARY KEY,
  user_id          BIGINT NOT NULL REFERENCES users(user_id),
  subject          TEXT NOT NULL,
  last_message_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  message_count    INT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS threads_user ON threads(user_id, last_message_at DESC);

-- The per-user mailbox index. Labels instead of folders: a message can be INBOX + WORK + STARRED.
-- System labels: INBOX, SENT, SPAM, TRASH. Archive = remove INBOX.
CREATE TABLE IF NOT EXISTS mailbox (
  user_id      BIGINT NOT NULL REFERENCES users(user_id),
  message_pk   BIGINT NOT NULL REFERENCES messages(message_pk),
  thread_id    BIGINT NOT NULL REFERENCES threads(thread_id),
  labels       TEXT[] NOT NULL DEFAULT '{}',
  is_read      BOOLEAN NOT NULL DEFAULT false,
  is_starred   BOOLEAN NOT NULL DEFAULT false,
  received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, message_pk)                  -- also the per-recipient dedupe
);
CREATE INDEX IF NOT EXISTS mailbox_labels ON mailbox USING GIN (labels);
CREATE INDEX IF NOT EXISTS mailbox_thread ON mailbox(user_id, thread_id);
CREATE INDEX IF NOT EXISTS mailbox_recent ON mailbox(user_id, received_at DESC);

CREATE TABLE IF NOT EXISTS user_labels (
  user_id  BIGINT NOT NULL REFERENCES users(user_id),
  name     TEXT NOT NULL,
  PRIMARY KEY (user_id, name)
);

-- Spam feedback per user ("report spam" / "not spam" teach the filter).
CREATE TABLE IF NOT EXISTS sender_feedback (
  user_id   BIGINT NOT NULL REFERENCES users(user_id),
  sender    TEXT NOT NULL,
  verdict   TEXT NOT NULL CHECK (verdict IN ('BLOCK', 'ALLOW')),
  PRIMARY KEY (user_id, sender)
);

-- Outbound queue (store-and-forward). Polled with FOR UPDATE SKIP LOCKED by MTA workers.
CREATE TABLE IF NOT EXISTS deliveries (
  delivery_id      BIGSERIAL PRIMARY KEY,
  message_pk       BIGINT NOT NULL REFERENCES messages(message_pk),
  sender_user_id   BIGINT NOT NULL REFERENCES users(user_id),
  envelope_from    TEXT NOT NULL,
  recipient        TEXT NOT NULL,
  domain           TEXT NOT NULL,
  status           TEXT NOT NULL CHECK (status IN ('QUEUED', 'SENDING', 'DEFERRED', 'DELIVERED', 'BOUNCED')),
  attempts         INT NOT NULL DEFAULT 0,
  next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  locked_at        TIMESTAMPTZ,
  mx_host          TEXT,
  last_response    TEXT,
  delivered_at     TIMESTAMPTZ,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (message_pk, recipient)
);
CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(next_attempt_at) WHERE status IN ('QUEUED', 'DEFERRED');
