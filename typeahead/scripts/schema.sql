-- Aggregated search counts: one row per (query, day). The raw query log is NOT kept here:
-- the aggregator rolls the stream up first (millions of searches -> a few thousand rows a day).
CREATE TABLE IF NOT EXISTS query_counts (
  query  text   NOT NULL,
  day    date   NOT NULL,
  count  bigint NOT NULL,
  PRIMARY KEY (query, day)
);
CREATE INDEX IF NOT EXISTS query_counts_day ON query_counts (day);

-- Words that must never be suggested (abuse, hate, piracy...). Applied when building AND serving.
CREATE TABLE IF NOT EXISTS blocklist (word text PRIMARY KEY);

-- Every trie build, for observability and rollback.
CREATE TABLE IF NOT EXISTS trie_builds (
  version   bigint PRIMARY KEY,
  built_at  timestamptz NOT NULL DEFAULT now(),
  queries   int NOT NULL,
  build_ms  int NOT NULL
);
