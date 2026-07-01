-- Query optimization indexes for high-throughput consume, offset, and DLQ paths

-- Faster topic name prefix listing (supports LIKE 'prefix%')
CREATE INDEX IF NOT EXISTS idx_topics_name_active
  ON topics (name)
  WHERE is_active = TRUE;

-- Partition metadata lookups by topic
CREATE INDEX IF NOT EXISTS idx_partitions_topic_index
  ON partitions (topic_id, partition_index);

-- Committed offset reverse lookup by partition (admin/debug)
CREATE INDEX IF NOT EXISTS idx_committed_offsets_partition
  ON committed_offsets (partition_id);

-- Stale member detection during rebalance
CREATE INDEX IF NOT EXISTS idx_members_heartbeat_active
  ON consumer_group_members (consumer_group_id, last_heartbeat_at)
  WHERE status IN ('active', 'joining');

-- Correlation tracing across messages
CREATE INDEX IF NOT EXISTS idx_messages_correlation_id
  ON messages (correlation_id)
  WHERE correlation_id IS NOT NULL;

-- DLQ cursor pagination (moved_to_dlq_at DESC, id DESC)
CREATE INDEX IF NOT EXISTS idx_dlq_pagination
  ON dead_letter_messages (moved_to_dlq_at DESC, id DESC)
  WHERE deleted_at IS NULL;

-- Retry queue polling by next retry time
CREATE INDEX IF NOT EXISTS idx_retry_next_retry
  ON message_retry_records (next_retry_at ASC)
  WHERE status IN ('pending', 'scheduled') AND next_retry_at IS NOT NULL;

-- Offset commit history time-range queries
CREATE INDEX IF NOT EXISTS idx_offset_history_group_time
  ON offset_commit_history (consumer_group_id, committed_at DESC);

-- Assignment lookup by group + generation
CREATE INDEX IF NOT EXISTS idx_assignments_group_generation
  ON partition_assignments (consumer_group_id, generation_id);
