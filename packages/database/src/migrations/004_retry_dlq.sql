-- Retry queue and dead letter queue for failed consumer processing

CREATE TABLE IF NOT EXISTS message_retry_records (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  consumer_group_id UUID NOT NULL REFERENCES consumer_groups(id) ON DELETE CASCADE,
  topic_id UUID NOT NULL REFERENCES topics(id) ON DELETE RESTRICT,
  partition_id UUID NOT NULL REFERENCES partitions(id) ON DELETE RESTRICT,
  message_id BIGINT NOT NULL REFERENCES messages(id) ON DELETE RESTRICT,
  message_offset BIGINT NOT NULL,
  member_id TEXT NOT NULL,
  retry_count INTEGER NOT NULL DEFAULT 0,
  max_retries INTEGER NOT NULL DEFAULT 3,
  failure_reason TEXT NOT NULL,
  last_failure_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  next_retry_at TIMESTAMPTZ,
  status TEXT NOT NULL DEFAULT 'pending',
  original_payload JSONB NOT NULL,
  message_key TEXT,
  headers JSONB NOT NULL DEFAULT '{}',
  content_type TEXT NOT NULL DEFAULT 'application/json',
  correlation_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_retry_group_partition_offset UNIQUE (consumer_group_id, partition_id, message_offset),
  CONSTRAINT chk_retry_count CHECK (retry_count >= 0),
  CONSTRAINT chk_retry_status CHECK (status IN ('pending', 'scheduled', 'exhausted', 'moved_to_dlq'))
);

CREATE TABLE IF NOT EXISTS dead_letter_messages (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  consumer_group_id UUID NOT NULL REFERENCES consumer_groups(id) ON DELETE CASCADE,
  topic_id UUID NOT NULL REFERENCES topics(id) ON DELETE RESTRICT,
  partition_id UUID NOT NULL REFERENCES partitions(id) ON DELETE RESTRICT,
  original_message_id BIGINT NOT NULL,
  original_offset BIGINT NOT NULL,
  original_payload JSONB NOT NULL,
  message_key TEXT,
  headers JSONB NOT NULL DEFAULT '{}',
  content_type TEXT NOT NULL DEFAULT 'application/json',
  correlation_id TEXT,
  failure_reason TEXT NOT NULL,
  retry_count INTEGER NOT NULL DEFAULT 0,
  last_failure_at TIMESTAMPTZ NOT NULL,
  moved_to_dlq_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  reprocessed_at TIMESTAMPTZ,
  reprocess_count INTEGER NOT NULL DEFAULT 0,
  reprocessed_message_id BIGINT,
  reprocessed_offset BIGINT,
  status TEXT NOT NULL DEFAULT 'pending',
  deleted_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT chk_dlq_status CHECK (status IN ('pending', 'reprocessed', 'deleted'))
);

CREATE INDEX IF NOT EXISTS idx_retry_group_status_next
  ON message_retry_records (consumer_group_id, status, next_retry_at);

CREATE INDEX IF NOT EXISTS idx_retry_member
  ON message_retry_records (consumer_group_id, member_id, status);

CREATE INDEX IF NOT EXISTS idx_dlq_group_topic
  ON dead_letter_messages (consumer_group_id, topic_id, status, moved_to_dlq_at DESC);

CREATE INDEX IF NOT EXISTS idx_dlq_status
  ON dead_letter_messages (status, moved_to_dlq_at DESC)
  WHERE deleted_at IS NULL;
