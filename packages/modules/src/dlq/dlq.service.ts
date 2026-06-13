import {
  ConflictError,
  ErrorCode,
  NotFoundError,
  UnprocessableError,
  type PublishedMessageResult,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type {
  ConsumerGroupRepository,
  DlqRepository,
  TopicRepository,
  TransactionManager,
} from '@streamforge/database';
import type { DlqCacheRepository } from '@streamforge/redis';
import { ProducerService } from '../producers/producer.service.js';

export interface ListDlqInput {
  groupId?: string;
  topic?: string;
  status?: Array<'pending' | 'reprocessed' | 'deleted'>;
  limit?: number;
  cursor?: string;
}

export interface ListDlqResult {
  messages: Array<{
    id: string;
    groupId: string;
    topic: string;
    partitionIndex: number;
    originalOffset: string;
    originalPayload: Record<string, unknown>;
    messageKey: string | null;
    headers: Record<string, unknown>;
    failureReason: string;
    retryCount: number;
    lastFailureAt: string;
    movedToDlqAt: string;
    status: string;
    reprocessedAt: string | null;
    reprocessCount: number;
  }>;
  nextCursor: string | null;
  hasMore: boolean;
}

export interface ReprocessDlqInput {
  dlqId: string;
  requestedBy: string;
  targetTopic?: string;
  preserveHeaders?: boolean;
}

export interface ReprocessDlqResult {
  dlqId: string;
  status: 'reprocessed';
  originalTopic: string;
  originalOffset: string;
  reprocessedMessage: PublishedMessageResult;
  reprocessedAt: string;
}

export interface DeleteDlqResult {
  dlqId: string;
  status: 'deleted';
  deletedAt: string;
}

export class DlqService {
  constructor(
    private readonly consumerGroupRepository: ConsumerGroupRepository,
    private readonly topicRepository: TopicRepository,
    private readonly dlqRepository: DlqRepository,
    private readonly producerService: ProducerService,
    private readonly transactionManager: TransactionManager,
    private readonly dlqCache: DlqCacheRepository,
    private readonly logger: Logger,
  ) {}

  async listDlqMessages(input: ListDlqInput): Promise<ListDlqResult> {
    let consumerGroupId: string | undefined;
    let topicId: string | undefined;

    if (input.groupId) {
      const group = await this.consumerGroupRepository.findGroupByGroupId(input.groupId);
      if (!group) {
        throw new NotFoundError(ErrorCode.GROUP_NOT_FOUND, `Consumer group '${input.groupId}' not found`);
      }
      consumerGroupId = group.id;
    }

    if (input.topic) {
      const topic = await this.topicRepository.findByName(input.topic);
      if (!topic) {
        throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, `Topic '${input.topic}' not found`);
      }
      topicId = topic.id;
    }

    const result = await this.dlqRepository.listDlqMessages({
      consumerGroupId,
      topicId,
      status: input.status,
      limit: input.limit,
      cursor: input.cursor,
    });

    return {
      messages: result.messages.map((message) => ({
        id: message.id,
        groupId: message.groupSlug ?? input.groupId ?? message.consumerGroupId,
        topic: message.topicName ?? '',
        partitionIndex: message.partitionIndex ?? 0,
        originalOffset: message.originalOffset.toString(),
        originalPayload: message.originalPayload,
        messageKey: message.messageKey,
        headers: message.headers,
        failureReason: message.failureReason,
        retryCount: message.retryCount,
        lastFailureAt: message.lastFailureAt.toISOString(),
        movedToDlqAt: message.movedToDlqAt.toISOString(),
        status: message.status,
        reprocessedAt: message.reprocessedAt?.toISOString() ?? null,
        reprocessCount: message.reprocessCount,
      })),
      nextCursor: result.nextCursor,
      hasMore: result.hasMore,
    };
  }

  async reprocessMessage(input: ReprocessDlqInput): Promise<ReprocessDlqResult> {
    const dlqMessage = await this.dlqRepository.findById(input.dlqId);
    if (!dlqMessage) {
      throw new NotFoundError(ErrorCode.DLQ_NOT_FOUND, `DLQ message '${input.dlqId}' not found`);
    }

    if (dlqMessage.status !== 'pending') {
      throw new ConflictError(
        ErrorCode.DLQ_ALREADY_REPROCESSED,
        `DLQ message '${input.dlqId}' is not eligible for reprocessing (status: ${dlqMessage.status})`,
      );
    }

    const targetTopic = input.targetTopic ?? dlqMessage.topicName;
    if (!targetTopic) {
      throw new UnprocessableError(ErrorCode.VALIDATION_ERROR, 'Target topic could not be resolved');
    }

    const headers = input.preserveHeaders !== false
      ? {
          ...dlqMessage.headers,
          'x-dlq-reprocess': 'true',
          'x-dlq-original-id': dlqMessage.id,
          'x-dlq-original-offset': dlqMessage.originalOffset.toString(),
          'x-dlq-reprocessed-by': input.requestedBy,
        }
      : {
          'x-dlq-reprocess': 'true',
          'x-dlq-original-id': dlqMessage.id,
        };

    const published = await this.producerService.publish({
      topic: targetTopic,
      key: dlqMessage.messageKey,
      payload: dlqMessage.originalPayload,
      headers,
      contentType: dlqMessage.contentType,
      correlationId: dlqMessage.correlationId ?? undefined,
      producerId: `dlq-reprocess:${input.requestedBy}`,
    });

    const updated = await this.transactionManager.runInTransaction(async (client) =>
      this.dlqRepository.markReprocessed(
        input.dlqId,
        published.messageId,
        published.offset,
        client,
      ),
    );

    const group = await this.consumerGroupRepository.findGroupById(dlqMessage.consumerGroupId);
    if (group) {
      await this.dlqCache.invalidateCount(group.groupId);
    }

    this.logger.info(
      {
        dlqId: input.dlqId,
        requestedBy: input.requestedBy,
        targetTopic,
        newMessageId: published.messageId.toString(),
        newOffset: published.offset.toString(),
      },
      'DLQ message reprocessed and republished',
    );

    return {
      dlqId: input.dlqId,
      status: 'reprocessed',
      originalTopic: targetTopic,
      originalOffset: dlqMessage.originalOffset.toString(),
      reprocessedMessage: published,
      reprocessedAt: updated.reprocessedAt!.toISOString(),
    };
  }

  async deleteMessage(dlqId: string): Promise<DeleteDlqResult> {
    const existing = await this.dlqRepository.findById(dlqId);
    if (!existing) {
      throw new NotFoundError(ErrorCode.DLQ_NOT_FOUND, `DLQ message '${dlqId}' not found`);
    }

    const deleted = await this.dlqRepository.softDelete(dlqId);
    const group = await this.consumerGroupRepository.findGroupById(existing.consumerGroupId);
    if (group) {
      await this.dlqCache.invalidateCount(group.groupId);
    }

    this.logger.info({ dlqId }, 'DLQ message deleted');

    return {
      dlqId,
      status: 'deleted',
      deletedAt: deleted.deletedAt!.toISOString(),
    };
  }
}
