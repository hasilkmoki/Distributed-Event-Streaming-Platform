import type {
  AcknowledgeMessagesResult,
  ConsumeMessagesResult,
  RegisterConsumerResult,
  SubscribeConsumerResult,
} from '@streamforge/modules';
import type {
  AcknowledgeMessageResponseDTO,
  ConsumeMessageResponseDTO,
  OffsetReadResponseDTO,
  RegisterConsumerResponseDTO,
  SubscribeConsumerResponseDTO,
} from '@streamforge/dto';
import type { OffsetWithLag } from '@streamforge/database';

export function toRegisterConsumerResponseDTO(
  result: RegisterConsumerResult,
): RegisterConsumerResponseDTO {
  return {
    member_uuid: result.memberUuid,
    group_id: result.groupId,
    member_id: result.memberId,
    client_id: result.clientId,
    status: result.status,
    session_timeout_ms: result.sessionTimeoutMs,
    registered_at: result.registeredAt.toISOString(),
  };
}

export function toSubscribeConsumerResponseDTO(
  result: SubscribeConsumerResult,
): SubscribeConsumerResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    generation_id: result.generationId.toString(),
    status: result.status,
    subscribed_topics: result.subscribedTopics,
    assignment: result.assignment.map((item) => ({
      topic: item.topic,
      partition_id: item.partitionId,
      partition_index: item.partitionIndex,
      starting_offset: item.startingOffset.toString(),
    })),
    updated_at: result.updatedAt.toISOString(),
  };
}

export function toConsumeMessageResponseDTO(
  result: ConsumeMessagesResult,
): ConsumeMessageResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    generation_id: result.generationId.toString(),
    records: result.records.map((record) => ({
      topic: record.topic,
      partition_id: record.partitionId,
      partition_index: record.partitionIndex,
      offset: record.offset.toString(),
      message_id: record.messageId.toString(),
      key: record.key,
      payload: record.payload,
      headers: record.headers,
      ingested_at: record.ingestedAt.toISOString(),
      event_timestamp: record.eventTimestamp?.toISOString() ?? null,
    })),
    record_count: result.records.length,
    next_offsets: result.nextOffsets.map((item) => ({
      topic: item.topic,
      partition_index: item.partitionIndex,
      next_offset: item.nextOffset.toString(),
    })),
  };
}

export function toAcknowledgeMessageResponseDTO(
  result: AcknowledgeMessagesResult,
): AcknowledgeMessageResponseDTO {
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

export function toOffsetReadResponseDTO(
  groupId: string,
  offsets: OffsetWithLag[],
): OffsetReadResponseDTO {
  return {
    group_id: groupId,
    offsets: offsets.map((offset) => ({
      topic: offset.topicName,
      partition_id: offset.partitionId,
      partition_index: offset.partitionIndex,
      committed_offset: offset.committedOffset.toString(),
      log_end_offset: offset.logEndOffset.toString(),
      oldest_offset: offset.oldestOffset.toString(),
      consumer_lag: offset.consumerLag.toString(),
      committed_at: offset.committedAt?.toISOString() ?? null,
      committed_by_member_id: offset.committedByMemberId,
    })),
  };
}
