import {
  ErrorCode,
  ForbiddenError,
  LIMITS,
  NotFoundError,
  UnprocessableError,
  type PartitionAssignment,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type {
  ConsumerGroupRepository,
  DlqRepository,
  MessageReadRepository,
  OffsetRepository,
  PartitionRepository,
  RetryRepository,
  TopicRepository,
  TransactionManager,
} from '@streamforge/database';
import type { AssignmentCacheRepository, RetryCacheRepository } from '@streamforge/redis';

export interface RetryMessageInput {
  groupId: string;
  memberId: string;
  topic: string;
  partitionIndex: number;
  offset: number;
  failureReason: string;
  generationId?: bigint;
}

export interface RetryMessageResult {
  groupId: string;
  memberId: string;
  topic: string;
  partitionIndex: number;
  offset: bigint;
  retryCount: number;
  maxRetries: number;
  status: 'scheduled' | 'moved_to_dlq';
  nextRetryAt: string | null;
  backoffMs: number | null;
  dlqId: string | null;
  offsetCommitted: boolean;
}

export interface RetryStatusResult {
  groupId: string;
  memberId: string | null;
  pendingCount: number;
  records: Array<{
    topic: string;
    partitionIndex: number;
    offset: string;
    retryCount: number;
    maxRetries: number;
    status: string;
    failureReason: string;
    lastFailureAt: string;
    nextRetryAt: string | null;
    readyForRetry: boolean;
  }>;
}

export function computeExponentialBackoffMs(
  retryCount: number,
  baseBackoffMs: number,
  maxBackoffMs: number,
): number {
  const exponent = Math.max(0, retryCount - 1);
  return Math.min(baseBackoffMs * 2 ** exponent, maxBackoffMs);
}

export function computeNextRetryAt(
  retryCount: number,
  baseBackoffMs: number,
  maxBackoffMs: number,
): Date {
  const delayMs = computeExponentialBackoffMs(retryCount, baseBackoffMs, maxBackoffMs);
  return new Date(Date.now() + delayMs);
}

export class RetryService {
  constructor(
    private readonly consumerGroupRepository: ConsumerGroupRepository,
    private readonly topicRepository: TopicRepository,
    private readonly partitionRepository: PartitionRepository,
    private readonly messageReadRepository: MessageReadRepository,
    private readonly retryRepository: RetryRepository,
    private readonly dlqRepository: DlqRepository,
    private readonly offsetRepository: OffsetRepository,
    private readonly transactionManager: TransactionManager,
    private readonly assignmentCache: AssignmentCacheRepository,
    private readonly retryCache: RetryCacheRepository,
    private readonly logger: Logger,
  ) {}

  async scheduleRetry(input: RetryMessageInput): Promise<RetryMessageResult> {
    const group = await this.requireGroup(input.groupId);
    const member = await this.requireMember(input.groupId, input.memberId);

    if (input.generationId !== undefined && input.generationId !== member.generationId) {
      throw new UnprocessableError(
        ErrorCode.GENERATION_STALE,
        'Generation ID is stale; re-subscribe before reporting failures',
      );
    }

    await this.validatePartitionOwnership(input, member);

    const topic = await this.topicRepository.findByName(input.topic);
    if (!topic) {
      throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, `Topic '${input.topic}' not found`);
    }

    const partition = await this.partitionRepository.findByTopicAndIndex(
      topic.id,
      input.partitionIndex,
    );
    if (!partition) {
      throw new UnprocessableError(
        ErrorCode.INVALID_PARTITION,
        `Partition ${input.partitionIndex} not found for topic '${input.topic}'`,
      );
    }

    const messageOffset = BigInt(input.offset);
    const message = await this.messageReadRepository.findByPartitionOffset(
      partition.id,
      messageOffset,
    );
    if (!message) {
      throw new NotFoundError(
        ErrorCode.MESSAGE_NOT_FOUND,
        `Message at offset ${input.offset} not found in partition ${input.partitionIndex}`,
      );
    }

    const maxRetries = Math.min(topic.retryMaxAttempts, LIMITS.DEFAULT_DLQ_MAX_RETRIES);
    const baseBackoffMs = topic.retryBaseBackoffMs;
    const maxBackoffMs = topic.retryMaxBackoffMs;

    const existing = await this.retryRepository.findRetryByGroupPartitionOffset(
      group.id,
      partition.id,
      messageOffset,
    );
    const newRetryCount = (existing?.retryCount ?? 0) + 1;

    let result: RetryMessageResult = {
      groupId: input.groupId,
      memberId: input.memberId,
      topic: input.topic,
      partitionIndex: input.partitionIndex,
      offset: messageOffset,
      retryCount: newRetryCount,
      maxRetries,
      status: 'scheduled',
      nextRetryAt: null,
      backoffMs: null,
      dlqId: null,
      offsetCommitted: false,
    };

    if (newRetryCount >= maxRetries) {
      await this.transactionManager.runInTransaction(async (client) => {
        const retryRecord = await this.retryRepository.upsertRetryRecord(
          {
            consumerGroupId: group.id,
            topicId: topic.id,
            partitionId: partition.id,
            messageId: message.id,
            messageOffset,
            memberId: input.memberId,
            retryCount: newRetryCount,
            maxRetries,
            failureReason: input.failureReason,
            nextRetryAt: null,
            status: 'exhausted',
            originalPayload: message.payload,
            messageKey: message.messageKey,
            headers: message.headers,
            contentType: message.contentType,
            correlationId: null,
          },
          client,
        );

        const dlqMessage = await this.dlqRepository.insertDlqMessage(
          {
            consumerGroupId: group.id,
            topicId: topic.id,
            partitionId: partition.id,
            originalMessageId: message.id,
            originalOffset: messageOffset,
            originalPayload: message.payload,
            messageKey: message.messageKey,
            headers: message.headers,
            contentType: message.contentType,
            correlationId: null,
            failureReason: input.failureReason,
            retryCount: newRetryCount,
            lastFailureAt: retryRecord.lastFailureAt,
          },
          client,
        );

        await this.retryRepository.markMovedToDlq(retryRecord.id, client);

        await this.offsetRepository.commitOffsetAtomic(
          {
            consumerGroupId: group.id,
            topicId: topic.id,
            partitionId: partition.id,
            committedOffset: messageOffset + 1n,
            committedByMemberId: input.memberId,
            committedMetadata: { reason: 'dlq_transfer', dlq_id: dlqMessage.id },
          },
          client,
        );

        result = {
          ...result,
          status: 'moved_to_dlq',
          dlqId: dlqMessage.id,
          offsetCommitted: true,
        };
      });

      this.logger.warn(
        {
          groupId: input.groupId,
          memberId: input.memberId,
          topic: input.topic,
          partitionIndex: input.partitionIndex,
          offset: messageOffset.toString(),
          retryCount: newRetryCount,
          dlqId: result.dlqId,
          failureReason: input.failureReason,
        },
        'Message moved to DLQ after max retries exhausted',
      );
    } else {
      const nextRetryAt = computeNextRetryAt(newRetryCount, baseBackoffMs, maxBackoffMs);
      const backoffMs = computeExponentialBackoffMs(newRetryCount, baseBackoffMs, maxBackoffMs);

      await this.retryRepository.upsertRetryRecord({
        consumerGroupId: group.id,
        topicId: topic.id,
        partitionId: partition.id,
        messageId: message.id,
        messageOffset,
        memberId: input.memberId,
        retryCount: newRetryCount,
        maxRetries,
        failureReason: input.failureReason,
        nextRetryAt,
        status: 'scheduled',
        originalPayload: message.payload,
        messageKey: message.messageKey,
        headers: message.headers,
        contentType: message.contentType,
        correlationId: null,
      });

      await this.retryCache.setRetrySchedule(
        input.groupId,
        partition.id,
        messageOffset,
        nextRetryAt,
        newRetryCount,
        backoffMs,
      );

      result = {
        ...result,
        nextRetryAt: nextRetryAt.toISOString(),
        backoffMs,
      };

      this.logger.info(
        {
          groupId: input.groupId,
          memberId: input.memberId,
          topic: input.topic,
          partitionIndex: input.partitionIndex,
          offset: messageOffset.toString(),
          retryCount: newRetryCount,
          maxRetries,
          nextRetryAt: nextRetryAt.toISOString(),
          backoffMs,
          failureReason: input.failureReason,
        },
        'Message scheduled for retry with exponential backoff',
      );
    }

    return result;
  }

  async getRetryStatus(
    groupId: string,
    memberId?: string,
    topicFilter?: string,
  ): Promise<RetryStatusResult> {
    const group = await this.requireGroup(groupId);
    let topicId: string | undefined;

    if (topicFilter) {
      const topic = await this.topicRepository.findByName(topicFilter);
      if (!topic) {
        throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, `Topic '${topicFilter}' not found`);
      }
      topicId = topic.id;
    }

    const records = await this.retryRepository.listRetryRecords({
      consumerGroupId: group.id,
      memberId,
      topicId,
    });

    const pendingCount = await this.retryRepository.countPendingRetries(group.id);
    const now = Date.now();

    return {
      groupId,
      memberId: memberId ?? null,
      pendingCount,
      records: records.map((record) => ({
        topic: record.topicName ?? '',
        partitionIndex: record.partitionIndex ?? 0,
        offset: record.messageOffset.toString(),
        retryCount: record.retryCount,
        maxRetries: record.maxRetries,
        status: record.status,
        failureReason: record.failureReason,
        lastFailureAt: record.lastFailureAt.toISOString(),
        nextRetryAt: record.nextRetryAt?.toISOString() ?? null,
        readyForRetry: record.nextRetryAt ? record.nextRetryAt.getTime() <= now : true,
      })),
    };
  }

  private async validatePartitionOwnership(
    input: RetryMessageInput,
    member: NonNullable<Awaited<ReturnType<ConsumerGroupRepository['findMember']>>>,
  ): Promise<void> {
    const cached = await this.assignmentCache.getAssignment(input.groupId, input.memberId);
    let assignments: PartitionAssignment[];

    if (cached && cached.generationId === member.generationId.toString()) {
      assignments = cached.assignments;
    } else {
      assignments = await this.consumerGroupRepository.getAssignmentsForMember(
        member.id,
        member.generationId,
      );
    }

    const ownsPartition = assignments.some(
      (assignment) =>
        assignment.topicName === input.topic && assignment.partitionIndex === input.partitionIndex,
    );

    if (!ownsPartition) {
      throw new ForbiddenError(
        ErrorCode.PARTITION_NOT_ASSIGNED,
        `Partition ${input.partitionIndex} of topic '${input.topic}' is not assigned to this consumer`,
      );
    }
  }

  private async requireGroup(groupId: string) {
    const group = await this.consumerGroupRepository.findGroupByGroupId(groupId);
    if (!group || !group.isActive) {
      throw new NotFoundError(ErrorCode.GROUP_NOT_FOUND, `Consumer group '${groupId}' not found`);
    }
    return group;
  }

  private async requireMember(groupId: string, memberId: string) {
    const member = await this.consumerGroupRepository.findMember(groupId, memberId);
    if (!member) {
      throw new NotFoundError(
        ErrorCode.MEMBER_NOT_FOUND,
        `Member '${memberId}' not found in group '${groupId}'`,
      );
    }
    return member;
  }
}
