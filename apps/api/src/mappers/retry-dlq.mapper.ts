import type {
  DeleteDlqResult,
  ListDlqResult,
  ReprocessDlqResult,
} from '@streamforge/modules';
import type {
  DeleteDlqResponseDTO,
  ListDlqResponseDTO,
  ReprocessDLQMessageResponseDTO,
  RetryMessageResponseDTO,
  RetryStatusResponseDTO,
} from '@streamforge/dto';
import type { RetryMessageResult, RetryStatusResult } from '@streamforge/modules';

export function toRetryMessageResponseDTO(result: RetryMessageResult): RetryMessageResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    topic: result.topic,
    partition_index: result.partitionIndex,
    offset: result.offset.toString(),
    retry_count: result.retryCount,
    max_retries: result.maxRetries,
    status: result.status,
    next_retry_at: result.nextRetryAt,
    backoff_ms: result.backoffMs,
    dlq_id: result.dlqId,
    offset_committed: result.offsetCommitted,
  };
}

export function toRetryStatusResponseDTO(result: RetryStatusResult): RetryStatusResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    pending_count: result.pendingCount,
    records: result.records.map((record) => ({
      topic: record.topic,
      partition_index: record.partitionIndex,
      offset: record.offset,
      retry_count: record.retryCount,
      max_retries: record.maxRetries,
      status: record.status,
      failure_reason: record.failureReason,
      last_failure_at: record.lastFailureAt,
      next_retry_at: record.nextRetryAt,
      ready_for_retry: record.readyForRetry,
    })),
  };
}

export function toListDlqResponseDTO(result: ListDlqResult): ListDlqResponseDTO {
  return {
    messages: result.messages.map((message) => ({
      id: message.id,
      group_id: message.groupId,
      topic: message.topic,
      partition_index: message.partitionIndex,
      original_offset: message.originalOffset,
      original_payload: message.originalPayload,
      message_key: message.messageKey,
      headers: message.headers,
      failure_reason: message.failureReason,
      retry_count: message.retryCount,
      last_failure_at: message.lastFailureAt,
      moved_to_dlq_at: message.movedToDlqAt,
      status: message.status,
      reprocessed_at: message.reprocessedAt,
      reprocess_count: message.reprocessCount,
    })),
    next_cursor: result.nextCursor,
    has_more: result.hasMore,
  };
}

export function toReprocessDlqResponseDTO(
  result: ReprocessDlqResult,
): ReprocessDLQMessageResponseDTO {
  return {
    dlq_id: result.dlqId,
    status: result.status,
    original_topic: result.originalTopic,
    original_offset: result.originalOffset,
    reprocessed_message: {
      topic: result.reprocessedMessage.topic,
      partition_id: result.reprocessedMessage.partitionId,
      partition_index: result.reprocessedMessage.partitionIndex,
      offset: result.reprocessedMessage.offset.toString(),
      message_id: result.reprocessedMessage.messageId.toString(),
      ingested_at: result.reprocessedMessage.ingestedAt.toISOString(),
      size_bytes: result.reprocessedMessage.sizeBytes,
      checksum: result.reprocessedMessage.checksum,
    },
    reprocessed_at: result.reprocessedAt,
  };
}

export function toDeleteDlqResponseDTO(result: DeleteDlqResult): DeleteDlqResponseDTO {
  return {
    dlq_id: result.dlqId,
    status: result.status,
    deleted_at: result.deletedAt,
  };
}
