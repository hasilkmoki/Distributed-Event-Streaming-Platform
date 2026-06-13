import type { Partition, Topic } from '@streamforge/core';
import type {
  BatchPublishResultDTO,
  PartitionResponseDTO,
  PublishResultDTO,
  TopicResponseDTO,
} from '@streamforge/dto';
import type { PublishedMessageResult } from '@streamforge/core';
import type { BatchPublishItemResult } from '@streamforge/modules';

export function toTopicResponseDTO(topic: Topic, partitions?: Partition[]): TopicResponseDTO {
  return {
    id: topic.id,
    name: topic.name,
    description: topic.description,
    partition_count: topic.partitionCount,
    replication_factor: topic.replicationFactor,
    retention_days: topic.retentionDays,
    max_message_bytes: topic.maxMessageBytes,
    retry_max_attempts: topic.retryMaxAttempts,
    retry_base_backoff_ms: topic.retryBaseBackoffMs,
    retry_max_backoff_ms: topic.retryMaxBackoffMs,
    cleanup_policy: topic.cleanupPolicy,
    is_active: topic.isActive,
    created_at: topic.createdAt.toISOString(),
    updated_at: topic.updatedAt.toISOString(),
    partitions: partitions?.map(toPartitionResponseDTO),
  };
}

export function toPartitionResponseDTO(partition: Partition): PartitionResponseDTO {
  return {
    partition_id: partition.id,
    partition_index: partition.partitionIndex,
    leader_broker_id: partition.leaderBrokerId,
    log_end_offset: partition.logEndOffset.toString(),
  };
}

export function toPublishResultDTO(result: PublishedMessageResult): PublishResultDTO {
  return {
    topic: result.topic,
    partition_id: result.partitionId,
    partition_index: result.partitionIndex,
    offset: result.offset.toString(),
    message_id: result.messageId.toString(),
    ingested_at: result.ingestedAt.toISOString(),
    size_bytes: result.sizeBytes,
    checksum: result.checksum,
  };
}

export function toBatchPublishResultDTO(
  topic: string,
  results: BatchPublishItemResult[],
  successCount: number,
  failureCount: number,
): BatchPublishResultDTO {
  return {
    topic,
    results: results.map((item) => ({
      index: item.index,
      status: item.status,
      partition_index: item.result?.partitionIndex,
      offset: item.result?.offset.toString(),
      message_id: item.result?.messageId.toString(),
      error: item.error,
    })),
    success_count: successCount,
    failure_count: failureCount,
  };
}
