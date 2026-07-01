export interface MetaResponse {
  request_id: string;
  timestamp: string;
  next_cursor?: string | null;
  has_more?: boolean;
  total_count?: number;
}

export interface SuccessEnvelope<T> {
  data: T;
  meta: MetaResponse;
}

export interface ErrorDetailDto {
  field?: string;
  message: string;
}

export interface ErrorEnvelope {
  error: {
    code: string;
    message: string;
    details: ErrorDetailDto[];
    request_id: string;
    timestamp: string;
  };
}

export interface CreateTopicDTO {
  name: string;
  description?: string;
  partition_count: number;
  replication_factor?: number;
  retention_days?: number;
  max_message_bytes?: number;
  retry_max_attempts?: number;
  retry_base_backoff_ms?: number;
  retry_max_backoff_ms?: number;
  cleanup_policy?: 'delete';
}

export interface PartitionResponseDTO {
  partition_id: string;
  partition_index: number;
  leader_broker_id: string | null;
  log_end_offset: string;
}

export interface TopicResponseDTO {
  id: string;
  name: string;
  description: string | null;
  partition_count: number;
  replication_factor: number;
  retention_days: number;
  max_message_bytes: number;
  retry_max_attempts: number;
  retry_base_backoff_ms: number;
  retry_max_backoff_ms: number;
  cleanup_policy: string;
  is_active: boolean;
  created_at: string;
  updated_at: string;
  partitions?: PartitionResponseDTO[];
}

export interface ListTopicsResponseDTO {
  topics: TopicResponseDTO[];
}

export interface PublishMessageDTO {
  topic: string;
  key?: string | null;
  partition?: number | null;
  payload: Record<string, unknown>;
  headers?: Record<string, unknown>;
  content_type?: string;
  event_timestamp?: string;
  producer_id?: string;
  correlation_id?: string;
  ack_mode?: 'leader_ack';
}

export interface BatchPublishMessageDTO {
  topic: string;
  messages: Array<{
    key?: string | null;
    partition?: number | null;
    payload: Record<string, unknown>;
    headers?: Record<string, unknown>;
    correlation_id?: string;
  }>;
  ack_mode?: 'leader_ack';
  atomic?: boolean;
}

export interface PublishResultDTO {
  topic: string;
  partition_id: string;
  partition_index: number;
  offset: string;
  message_id: string;
  ingested_at: string;
  size_bytes: number;
  checksum: string | null;
}

export interface BatchPublishResultDTO {
  topic: string;
  results: Array<{
    index: number;
    status: 'success' | 'failure';
    partition_index?: number;
    offset?: string;
    message_id?: string;
    error?: string;
  }>;
  success_count: number;
  failure_count: number;
}

export interface ListTopicsQueryDTO {
  limit?: number;
  cursor?: string;
  is_active?: boolean;
  name_prefix?: string;
}

export interface RegisterConsumerDTO {
  group_id: string;
  member_id: string;
  client_id?: string;
  host?: string;
  session_timeout_ms?: number;
  max_poll_interval_ms?: number;
}

export interface RegisterConsumerResponseDTO {
  member_uuid: string;
  group_id: string;
  member_id: string;
  client_id: string | null;
  status: string;
  session_timeout_ms: number;
  registered_at: string;
}

export interface SubscribeConsumerDTO {
  group_id: string;
  member_id: string;
  topics: string[];
}

export interface SubscribeConsumerResponseDTO {
  group_id: string;
  member_id: string;
  generation_id: string;
  status: string;
  subscribed_topics: string[];
  assignment: Array<{
    topic: string;
    partition_id: string;
    partition_index: number;
    starting_offset: string;
  }>;
  updated_at: string;
}

export interface ConsumeMessageQueryDTO {
  group_id: string;
  member_id: string;
  max_records?: number;
  max_bytes?: number;
}

export interface ConsumedRecordDTO {
  topic: string;
  partition_id: string;
  partition_index: number;
  offset: string;
  message_id: string;
  key: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  ingested_at: string;
  event_timestamp: string | null;
}

export interface ConsumeMessageResponseDTO {
  group_id: string;
  member_id: string;
  generation_id: string;
  records: ConsumedRecordDTO[];
  record_count: number;
  next_offsets: Array<{
    topic: string;
    partition_index: number;
    next_offset: string;
  }>;
}

export interface CommitOffsetDTO {
  group_id: string;
  member_id: string;
  offsets: Array<{
    topic: string;
    partition_index: number;
    offset: number;
  }>;
  metadata?: Record<string, unknown>;
}

export interface CommitOffsetResponseDTO {
  group_id: string;
  committed: Array<{
    topic: string;
    partition_id: string;
    partition_index: number;
    committed_offset: string;
    committed_at: string;
    was_updated: boolean;
  }>;
  consumer_lag: Array<{
    topic: string;
    partition_index: number;
    lag: string;
  }>;
}

export interface ResetOffsetDTO {
  group_id: string;
  requested_by: string;
  reason: string;
  partitions: Array<{
    topic: string;
    partition_index: number;
    reset_to: 'earliest' | 'latest' | 'offset';
    offset?: number;
  }>;
}

export interface ResetOffsetResponseDTO {
  group_id: string;
  reset_results: Array<{
    topic: string;
    partition_index: number;
    previous_offset: string | null;
    new_offset: string;
    reset_at: string;
  }>;
}

export interface ConsumerOffsetsResponseDTO {
  group_id: string;
  member_id: string;
  generation_id: string;
  recovery_ready: boolean;
  offsets: Array<{
    topic: string;
    partition_id: string;
    partition_index: number;
    committed_offset: string;
    next_fetch_offset: string;
    log_end_offset: string;
    oldest_offset: string;
    consumer_lag: string;
    committed_at: string | null;
    committed_by_member_id: string | null;
  }>;
}

export interface RecoveryPositionsResponseDTO {
  group_id: string;
  member_id: string;
  resumed_from_committed: boolean;
  positions: Array<{
    topic: string;
    partition_index: number;
    partition_id: string;
    committed_offset: string;
    next_fetch_offset: string;
    log_end_offset: string;
    consumer_lag: string;
  }>;
}

export interface AcknowledgeMessageDTO {
  group_id: string;
  member_id: string;
  generation_id?: string;
  offsets: Array<{
    topic: string;
    partition_index: number;
    offset: number;
  }>;
  metadata?: Record<string, unknown>;
}

export interface AcknowledgeMessageResponseDTO {
  group_id: string;
  committed: Array<{
    topic: string;
    partition_id: string;
    partition_index: number;
    committed_offset: string;
    committed_at: string;
  }>;
  consumer_lag: Array<{
    topic: string;
    partition_index: number;
    lag: string;
  }>;
}

export interface OffsetReadQueryDTO {
  group_id: string;
  topic?: string;
  include_lag?: boolean;
}

export interface OffsetReadResponseDTO {
  group_id: string;
  offsets: Array<{
    topic: string;
    partition_id: string;
    partition_index: number;
    committed_offset: string;
    log_end_offset: string;
    oldest_offset: string;
    consumer_lag: string;
    committed_at: string | null;
    committed_by_member_id: string | null;
  }>;
}

export interface CreateConsumerGroupDTO {
  group_id: string;
  description?: string;
  session_timeout_ms?: number;
  max_poll_interval_ms?: number;
  assignment_strategy?: 'round_robin' | 'range';
}

export interface CreateConsumerGroupResponseDTO {
  id: string;
  group_id: string;
  description: string | null;
  assignment_strategy: string;
  session_timeout_ms: number;
  max_poll_interval_ms: number;
  created_at: string;
}

export interface JoinGroupDTO {
  group_id: string;
  member_id: string;
  topics: string[];
  client_id?: string;
  host?: string;
}

export interface JoinGroupResponseDTO {
  group_id: string;
  member_id: string;
  member_uuid: string;
  generation_id: string;
  status: string;
  subscribed_topics: string[];
  assignment: Array<{
    topic: string;
    partition_id: string;
    partition_index: number;
    starting_offset: string;
  }>;
  joined_at: string;
}

export interface LeaveGroupDTO {
  group_id: string;
  member_id: string;
}

export interface LeaveGroupResponseDTO {
  group_id: string;
  member_id: string;
  left_at: string;
  rebalance_triggered: boolean;
  new_generation_id: string | null;
}

export interface GroupStatusResponseDTO {
  group_id: string;
  description: string | null;
  assignment_strategy: string;
  generation_id: string | null;
  rebalance_status: string;
  members_active: number;
  members_total: number;
  total_partitions_assigned: number;
  members: Array<{
    member_id: string;
    member_uuid: string;
    status: string;
    host: string | null;
    assigned_partitions: number;
    last_heartbeat_at: string;
  }>;
  assignments: Array<{
    member_id: string;
    topic: string;
    partition_index: number;
    partition_id: string;
  }>;
  lag_summary: {
    total_lag: string;
    partitions_lagging: number;
  };
}

export interface RetryMessageDTO {
  group_id: string;
  member_id: string;
  generation_id?: string;
  topic: string;
  partition_index: number;
  offset: number;
  failure_reason: string;
}

export interface RetryMessageResponseDTO {
  group_id: string;
  member_id: string;
  topic: string;
  partition_index: number;
  offset: string;
  retry_count: number;
  max_retries: number;
  status: 'scheduled' | 'moved_to_dlq';
  next_retry_at: string | null;
  backoff_ms: number | null;
  dlq_id: string | null;
  offset_committed: boolean;
}

export interface RetryStatusResponseDTO {
  group_id: string;
  member_id: string | null;
  pending_count: number;
  records: Array<{
    topic: string;
    partition_index: number;
    offset: string;
    retry_count: number;
    max_retries: number;
    status: string;
    failure_reason: string;
    last_failure_at: string;
    next_retry_at: string | null;
    ready_for_retry: boolean;
  }>;
}

export interface ReprocessDLQMessageDTO {
  dlq_id: string;
  requested_by: string;
  target_topic?: string;
  preserve_headers?: boolean;
}

export interface ReprocessDLQMessageResponseDTO {
  dlq_id: string;
  status: 'reprocessed';
  original_topic: string;
  original_offset: string;
  reprocessed_message: PublishResultDTO;
  reprocessed_at: string;
}

export interface ListDlqResponseDTO {
  messages: Array<{
    id: string;
    group_id: string;
    topic: string;
    partition_index: number;
    original_offset: string;
    original_payload: Record<string, unknown>;
    message_key: string | null;
    headers: Record<string, unknown>;
    failure_reason: string;
    retry_count: number;
    last_failure_at: string;
    moved_to_dlq_at: string;
    status: string;
    reprocessed_at: string | null;
    reprocess_count: number;
  }>;
  next_cursor: string | null;
  has_more: boolean;
}

export interface DeleteDlqResponseDTO {
  dlq_id: string;
  status: 'deleted';
  deleted_at: string;
}

export interface PlatformMetricsResponseDTO {
  throughput: {
    messages_per_second: number;
    messages_published_total: number;
    messages_consumed_total: number;
  };
  latency: {
    publish_ms: { avg: number; p99: number; count: number };
    consume_ms: { avg: number; p99: number; count: number };
    api_response_ms: { avg: number; p99: number; count: number };
  };
  entities: {
    active_topics: number;
    active_consumer_groups: number;
    active_consumers: number;
  };
  queues: {
    retry_pending: number;
    dlq_pending: number;
  };
  lag: {
    total_lag: string;
    partitions_lagging: number;
  };
  cache: {
    hit_rate: number;
    hits: number;
    misses: number;
  };
  uptime_seconds: number;
  updated_at: string;
}

export interface SystemStatusResponseDTO {
  status: 'operational' | 'degraded' | 'down';
  uptime_seconds: number;
  started_at: string;
  postgres: { healthy: boolean; latency_ms: number };
  redis: { healthy: boolean; latency_ms: number };
  services: { api: 'up' | 'down'; websocket: 'up' | 'down' };
  counts: {
    active_topics: number;
    active_consumer_groups: number;
    active_consumers: number;
    retry_pending: number;
    dlq_pending: number;
  };
  lag: { total_lag: string; partitions_lagging: number };
  timestamp: string;
}

export interface TopicMetricsResponseDTO {
  topics: Array<{
    topic_id: string;
    topic_name: string;
    partition_count: number;
    message_count: string;
    log_end_offset: string;
    consumer_lag: string;
  }>;
}

export interface ConsumerMetricsResponseDTO {
  groups: Array<{
    group_id: string;
    group_slug: string;
    active_members: number;
    total_members: number;
    assigned_partitions: number;
    total_lag: string;
    partitions_lagging: number;
  }>;
}
