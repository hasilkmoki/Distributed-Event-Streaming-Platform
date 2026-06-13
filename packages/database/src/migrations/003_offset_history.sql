-- Offset commit audit history for recovery tracking and admin operations

CREATE TABLE IF NOT EXISTS offset_commit_history (
  id BIGSERIAL PRIMARY KEY,
  consumer_group_id UUID NOT NULL REFERENCES consumer_groups(id) ON DELETE CASCADE,
  topic_id UUID NOT NULL REFERENCES topics(id) ON DELETE RESTRICT,
  partition_id UUID NOT NULL REFERENCES partitions(id) ON DELETE RESTRICT,
  previous_offset BIGINT,
  new_offset BIGINT NOT NULL,
  committed_by_member_id TEXT,
  action TEXT NOT NULL DEFAULT 'commit',
  reason TEXT,
  committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_offset_history_group_partition
  ON offset_commit_history (consumer_group_id, partition_id, committed_at DESC);

CREATE INDEX IF NOT EXISTS idx_offset_history_action
  ON offset_commit_history (action, committed_at DESC);
