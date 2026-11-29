-- PostgreSQL schema.
--   metadata (ACID: a revoked user must lose access immediately): users, documents, permissions
--   durable edit history: document_operations (the source of truth), document_snapshots
--   user-visible history: document_versions
-- Presence and live connections are deliberately NOT here: they are ephemeral.

CREATE TABLE IF NOT EXISTS users (
  user_id     TEXT PRIMARY KEY,
  name        TEXT NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS documents (
  document_id       TEXT PRIMARY KEY,
  owner_id          TEXT NOT NULL REFERENCES users(user_id),
  title             TEXT NOT NULL,
  current_sequence  BIGINT NOT NULL DEFAULT 0,   -- latest accepted operation
  owner_epoch       BIGINT NOT NULL DEFAULT 0,   -- fencing token: bumped on every ownership change
  owner_server      TEXT,                        -- collaboration server that holds the live session
  status            TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DELETED')),
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS documents_owner ON documents(owner_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS document_permissions (
  document_id  TEXT NOT NULL REFERENCES documents(document_id),
  user_id      TEXT NOT NULL REFERENCES users(user_id),
  role         TEXT NOT NULL CHECK (role IN ('OWNER', 'EDITOR', 'COMMENTER', 'VIEWER')),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (document_id, user_id)
);
CREATE INDEX IF NOT EXISTS permissions_user ON document_permissions(user_id);

-- Every accepted operation, in authoritative order. Stored in its TRANSFORMED form (what was
-- actually applied at `sequence`), so replaying them in order rebuilds the document exactly.
CREATE TABLE IF NOT EXISTS document_operations (
  document_id   TEXT NOT NULL REFERENCES documents(document_id),
  sequence      BIGINT NOT NULL,
  operation_id  TEXT NOT NULL,       -- client-generated: retries are deduplicated
  user_id       TEXT NOT NULL,
  client_id     TEXT,
  base_version  BIGINT NOT NULL,     -- version the client created it against (audit/debug)
  operation     JSONB NOT NULL,      -- TextOperation components
  owner_epoch   BIGINT NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (document_id, sequence),
  UNIQUE (document_id, operation_id)
);
CREATE INDEX IF NOT EXISTS operations_user ON document_operations(document_id, user_id);

-- Full content at a sequence: load = latest snapshot + the ops after it (no replay from zero).
CREATE TABLE IF NOT EXISTS document_snapshots (
  document_id  TEXT NOT NULL REFERENCES documents(document_id),
  sequence     BIGINT NOT NULL,
  content      TEXT NOT NULL,        -- large docs: object storage reference instead
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (document_id, sequence)
);

-- Named, user-visible revisions (checkpoints). Restoring one creates a NEW revision.
CREATE TABLE IF NOT EXISTS document_versions (
  version_id   TEXT PRIMARY KEY,
  document_id  TEXT NOT NULL REFERENCES documents(document_id),
  name         TEXT,
  sequence     BIGINT NOT NULL,
  created_by   TEXT NOT NULL REFERENCES users(user_id),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS versions_doc ON document_versions(document_id, sequence DESC);
