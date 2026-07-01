-- StreamForge initial schema: topics, partitions, messages

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS brokers (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  broker_id TEXT NOT NULL UNIQUE,
  host TEXT NOT NULL,
  port INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'active',
  last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  registered_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topics (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name TEXT NOT NULL UNIQUE,
  description TEXT,
  partition_count INTEGER NOT NULL,
  replication_factor SMALLINT NOT NULL DEFAULT 1,
  retention_days INTEGER NOT NULL DEFAULT 7,
  max_message_bytes INTEGER NOT NULL DEFAULT 1048576,
  retry_max_attempts SMALLINT NOT NULL DEFAULT 5,
  retry_base_backoff_ms INTEGER NOT NULL DEFAULT 1000,
  retry_max_backoff_ms INTEGER NOT NULL DEFAULT 300000,
  cleanup_policy TEXT NOT NULL DEFAULT 'delete',
  is_active BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT chk_topics_partition_count CHECK (partition_count >= 1 AND partition_count <= 256),
  CONSTRAINT chk_topics_retention CHECK (retention_days >= 1 AND retention_days <= 365)
);

CREATE TABLE IF NOT EXISTS partitions (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  topic_id UUID NOT NULL REFERENCES topics(id) ON DELETE RESTRICT,
  partition_index INTEGER NOT NULL,
  leader_broker_id UUID REFERENCES brokers(id) ON DELETE SET NULL,
  log_end_offset BIGINT NOT NULL DEFAULT 0,
  message_count BIGINT NOT NULL DEFAULT 0,
  oldest_offset BIGINT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_partitions_topic_index UNIQUE (topic_id, partition_index),
  CONSTRAINT chk_partitions_offset CHECK (log_end_offset >= 0)
);

CREATE TABLE IF NOT EXISTS messages (
  id BIGSERIAL PRIMARY KEY,
  topic_id UUID NOT NULL REFERENCES topics(id) ON DELETE RESTRICT,
  partition_id UUID NOT NULL REFERENCES partitions(id) ON DELETE RESTRICT,
  "offset" BIGINT NOT NULL,
  message_key TEXT,
  payload JSONB NOT NULL,
  headers JSONB NOT NULL DEFAULT '{}',
  content_type TEXT NOT NULL DEFAULT 'application/json',
  producer_id TEXT,
  correlation_id TEXT,
  event_timestamp TIMESTAMPTZ,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  size_bytes INTEGER NOT NULL,
  checksum TEXT,
  CONSTRAINT uq_messages_partition_offset UNIQUE (partition_id, "offset"),
  CONSTRAINT chk_messages_offset CHECK ("offset" >= 0)
);

CREATE INDEX IF NOT EXISTS idx_messages_fetch ON messages (partition_id, "offset");
CREATE INDEX IF NOT EXISTS idx_messages_topic_ingested ON messages (topic_id, ingested_at);
CREATE INDEX IF NOT EXISTS idx_topics_active ON topics (is_active) WHERE is_active = TRUE;
