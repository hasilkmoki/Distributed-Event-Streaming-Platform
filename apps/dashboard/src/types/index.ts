export interface ApiMeta {
  request_id: string;
  timestamp: string;
  next_cursor?: string;
  has_more?: boolean;
}

export interface ApiEnvelope<T> {
  data: T;
  meta: ApiMeta;
}

export interface ApiError {
  error: {
    code: string;
    message: string;
    details: Array<{ field?: string; message: string }>;
    request_id: string;
    timestamp: string;
  };
}

export interface PlatformMetrics {
  throughput: {
    messages_per_second: number;
    messages_published_total: number;
    messages_consumed_total: number;
  };
  latency: {
    publish_ms: LatencyStats;
    consume_ms: LatencyStats;
    api_response_ms: LatencyStats;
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

export interface LatencyStats {
  avg: number;
  p99: number;
  count: number;
}

export interface SystemStatus {
  status: 'operational' | 'degraded' | 'down';
  uptime_seconds: number;
  started_at: string;
  postgres: HealthProbe;
  redis: HealthProbe;
  services: {
    api: 'up' | 'down';
    websocket: 'up' | 'down';
  };
  counts: {
    active_topics: number;
    active_consumer_groups: number;
    active_consumers: number;
    retry_pending: number;
    dlq_pending: number;
  };
  lag: {
    total_lag: string;
    partitions_lagging: number;
  };
  timestamp: string;
}

export interface HealthProbe {
  healthy: boolean;
  latency_ms: number;
}

export interface HealthCheck {
  status: 'healthy' | 'degraded' | 'down';
  timestamp: string;
  postgres: HealthProbe;
  redis: HealthProbe;
  metrics?: PlatformMetrics;
}

export interface TopicMetric {
  topic_id: string;
  topic_name: string;
  partition_count: number;
  message_count: string;
  log_end_offset: string;
  consumer_lag: string;
}

export interface ConsumerGroupMetric {
  group_id: string;
  group_slug: string;
  active_members: number;
  total_members: number;
  assigned_partitions: number;
  total_lag: string;
  partitions_lagging: number;
}

export interface TopicListItem {
  id: string;
  name: string;
  partition_count: number;
  is_active: boolean;
  created_at: string;
}

export interface DlqMessage {
  id: string;
  group_id: string;
  topic: string;
  partition_index: number;
  original_offset: string;
  failure_reason: string;
  status: string;
  moved_to_dlq_at: string;
}

export interface LiveStreamEvent {
  type: string;
  timestamp: string;
  payload: Record<string, unknown>;
}
