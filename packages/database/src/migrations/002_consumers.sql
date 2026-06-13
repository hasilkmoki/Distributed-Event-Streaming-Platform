-- Consumer groups, members, assignments, and offset tracking

CREATE TABLE IF NOT EXISTS consumer_groups (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  group_id TEXT NOT NULL UNIQUE,
  description TEXT,
  offset_commit_mode TEXT NOT NULL DEFAULT 'manual',
  auto_commit_interval_ms INTEGER,
  session_timeout_ms INTEGER NOT NULL DEFAULT 30000,
  max_poll_interval_ms INTEGER NOT NULL DEFAULT 300000,
  assignment_strategy TEXT NOT NULL DEFAULT 'range',
  is_active BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS consumer_group_generations (
  id BIGSERIAL PRIMARY KEY,
  consumer_group_id UUID NOT NULL REFERENCES consumer_groups(id) ON DELETE CASCADE,
  generation_id BIGINT NOT NULL,
  is_active BOOLEAN NOT NULL DEFAULT FALSE,
  rebalance_reason TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ,
  CONSTRAINT uq_generations_group_gen UNIQUE (consumer_group_id, generation_id)
);

CREATE TABLE IF NOT EXISTS consumer_group_members (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  consumer_group_id UUID NOT NULL REFERENCES consumer_groups(id) ON DELETE CASCADE,
  member_id TEXT NOT NULL,
  client_id TEXT,
  host TEXT,
  subscribed_topic_ids UUID[] NOT NULL DEFAULT '{}',
  generation_id BIGINT NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'joining',
  last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  left_at TIMESTAMPTZ,
  CONSTRAINT uq_members_group_member UNIQUE (consumer_group_id, member_id)
);

CREATE TABLE IF NOT EXISTS partition_assignments (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  generation_id BIGINT NOT NULL,
  consumer_group_id UUID NOT NULL REFERENCES consumer_groups(id) ON DELETE CASCADE,
  member_uuid UUID NOT NULL REFERENCES consumer_group_members(id) ON DELETE CASCADE,
  partition_id UUID NOT NULL REFERENCES partitions(id) ON DELETE RESTRICT,
  assigned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_assignments_generation_partition UNIQUE (generation_id, partition_id)
);

CREATE TABLE IF NOT EXISTS committed_offsets (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  consumer_group_id UUID NOT NULL REFERENCES consumer_groups(id) ON DELETE CASCADE,
  topic_id UUID NOT NULL REFERENCES topics(id) ON DELETE RESTRICT,
  partition_id UUID NOT NULL REFERENCES partitions(id) ON DELETE RESTRICT,
  committed_offset BIGINT NOT NULL DEFAULT 0,
  committed_metadata JSONB NOT NULL DEFAULT '{}',
  committed_by_member_id TEXT,
  committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_committed_offsets_group_partition UNIQUE (consumer_group_id, partition_id),
  CONSTRAINT chk_committed_offset CHECK (committed_offset >= 0)
);

CREATE INDEX IF NOT EXISTS idx_members_group_status ON consumer_group_members (consumer_group_id, status);
CREATE INDEX IF NOT EXISTS idx_assignments_member ON partition_assignments (member_uuid, generation_id);
CREATE INDEX IF NOT EXISTS idx_committed_offsets_group ON committed_offsets (consumer_group_id);
CREATE INDEX IF NOT EXISTS idx_generations_active ON consumer_group_generations (consumer_group_id, is_active)
  WHERE is_active = TRUE;
