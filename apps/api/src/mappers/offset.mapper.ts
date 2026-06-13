import type {
  CommitOffsetsResult,
  ConsumerOffsetsResult,
  RecoveryPositionsResult,
  ResetOffsetsResult,
} from '@streamforge/modules';
import type {
  CommitOffsetResponseDTO,
  ConsumerOffsetsResponseDTO,
  RecoveryPositionsResponseDTO,
  ResetOffsetResponseDTO,
} from '@streamforge/dto';
import type { AcknowledgeMessagesResult } from '@streamforge/modules';

export function toCommitOffsetResponseDTO(result: CommitOffsetsResult): CommitOffsetResponseDTO {
  return {
    group_id: result.groupId,
    committed: result.committed.map((item) => ({
      topic: item.topic,
      partition_id: item.partitionId,
      partition_index: item.partitionIndex,
      committed_offset: item.committedOffset.toString(),
      committed_at: item.committedAt.toISOString(),
      was_updated: item.wasUpdated,
    })),
    consumer_lag: result.consumerLag.map((item) => ({
      topic: item.topic,
      partition_index: item.partitionIndex,
      lag: item.lag.toString(),
    })),
  };
}

export function toAcknowledgeMessageResponseDTOFromCommit(
  result: CommitOffsetsResult | AcknowledgeMessagesResult,
): import('@streamforge/dto').AcknowledgeMessageResponseDTO {
  return {
    group_id: result.groupId,
    committed: result.committed.map((item) => ({
      topic: item.topic,
      partition_id: item.partitionId,
      partition_index: item.partitionIndex,
      committed_offset: item.committedOffset.toString(),
      committed_at: item.committedAt.toISOString(),
    })),
    consumer_lag: result.consumerLag.map((item) => ({
      topic: item.topic,
      partition_index: item.partitionIndex,
      lag: item.lag.toString(),
    })),
  };
}

export function toResetOffsetResponseDTO(result: ResetOffsetsResult): ResetOffsetResponseDTO {
  return {
    group_id: result.groupId,
    reset_results: result.resetResults.map((item) => ({
      topic: item.topic,
      partition_index: item.partitionIndex,
      previous_offset: item.previousOffset,
      new_offset: item.newOffset,
      reset_at: item.resetAt,
    })),
  };
}

export function toConsumerOffsetsResponseDTO(
  result: ConsumerOffsetsResult,
): ConsumerOffsetsResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    generation_id: result.generationId,
    recovery_ready: result.recoveryReady,
    offsets: result.offsets.map((offset) => ({
      topic: offset.topicName,
      partition_id: offset.partitionId,
      partition_index: offset.partitionIndex,
      committed_offset: offset.committedOffset.toString(),
      next_fetch_offset: offset.nextFetchOffset.toString(),
      log_end_offset: offset.logEndOffset.toString(),
      oldest_offset: offset.oldestOffset.toString(),
      consumer_lag: offset.consumerLag.toString(),
      committed_at: offset.committedAt?.toISOString() ?? null,
      committed_by_member_id: offset.committedByMemberId,
    })),
  };
}

export function toRecoveryPositionsResponseDTO(
  result: RecoveryPositionsResult,
): RecoveryPositionsResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    resumed_from_committed: result.resumedFromCommitted,
    positions: result.positions.map((position) => ({
      topic: position.topic,
      partition_index: position.partitionIndex,
      partition_id: position.partitionId,
      committed_offset: position.committedOffset,
      next_fetch_offset: position.nextFetchOffset,
      log_end_offset: position.logEndOffset,
      consumer_lag: position.consumerLag,
    })),
  };
}
