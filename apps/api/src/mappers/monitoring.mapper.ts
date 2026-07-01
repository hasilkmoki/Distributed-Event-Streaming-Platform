import type {
  ConsumerMetricsResponseDTO,
  PlatformMetricsResponseDTO,
  SystemStatusResponseDTO,
  TopicMetricsResponseDTO,
} from '@streamforge/dto';
import type { PlatformMetricsSnapshot } from '@streamforge/core';
import type { ConsumerGroupMetricRow, TopicMetricRow } from '@streamforge/database';
import type { SystemStatusResult } from '@streamforge/modules';

export function toPlatformMetricsResponseDTO(
  metrics: PlatformMetricsSnapshot,
): PlatformMetricsResponseDTO {
  return {
    throughput: {
      messages_per_second: metrics.throughput.messagesPerSecond,
      messages_published_total: metrics.throughput.messagesPublishedTotal,
      messages_consumed_total: metrics.throughput.messagesConsumedTotal,
    },
    latency: {
      publish_ms: metrics.latency.publishMs,
      consume_ms: metrics.latency.consumeMs,
      api_response_ms: metrics.latency.apiResponseMs,
    },
    entities: {
      active_topics: metrics.entities.activeTopics,
      active_consumer_groups: metrics.entities.activeConsumerGroups,
      active_consumers: metrics.entities.activeConsumers,
    },
    queues: {
      retry_pending: metrics.queues.retryPending,
      dlq_pending: metrics.queues.dlqPending,
    },
    lag: {
      total_lag: metrics.lag.totalLag,
      partitions_lagging: metrics.lag.partitionsLagging,
    },
    cache: {
      hit_rate: metrics.cache.hitRate,
      hits: metrics.cache.hits,
      misses: metrics.cache.misses,
    },
    uptime_seconds: metrics.uptimeSeconds,
    updated_at: metrics.updatedAt,
  };
}

export function toSystemStatusResponseDTO(status: SystemStatusResult): SystemStatusResponseDTO {
  return {
    status: status.status,
    uptime_seconds: status.uptimeSeconds,
    started_at: status.startedAt,
    postgres: {
      healthy: status.postgres.healthy,
      latency_ms: status.postgres.latencyMs,
    },
    redis: {
      healthy: status.redis.healthy,
      latency_ms: status.redis.latencyMs,
    },
    services: status.services,
    counts: {
      active_topics: status.counts.activeTopics,
      active_consumer_groups: status.counts.activeConsumerGroups,
      active_consumers: status.counts.activeConsumers,
      retry_pending: status.counts.retryPending,
      dlq_pending: status.counts.dlqPending,
    },
    lag: {
      total_lag: status.lag.totalLag,
      partitions_lagging: status.lag.partitionsLagging,
    },
    timestamp: status.timestamp,
  };
}

export function toTopicMetricsResponseDTO(topics: TopicMetricRow[]): TopicMetricsResponseDTO {
  return {
    topics: topics.map((topic) => ({
      topic_id: topic.topicId,
      topic_name: topic.topicName,
      partition_count: topic.partitionCount,
      message_count: topic.messageCount.toString(),
      log_end_offset: topic.logEndOffset.toString(),
      consumer_lag: topic.consumerLag.toString(),
    })),
  };
}

export function toConsumerMetricsResponseDTO(
  groups: ConsumerGroupMetricRow[],
): ConsumerMetricsResponseDTO {
  return {
    groups: groups.map((group) => ({
      group_id: group.groupId,
      group_slug: group.groupSlug,
      active_members: group.activeMembers,
      total_members: group.totalMembers,
      assigned_partitions: group.assignedPartitions,
      total_lag: group.totalLag.toString(),
      partitions_lagging: group.partitionsLagging,
    })),
  };
}
