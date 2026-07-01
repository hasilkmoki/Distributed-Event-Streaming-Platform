import {
  ErrorCode,
  LIMITS,
  UnprocessableError,
  type MessagePublishedEvent,
  type PublishedMessageResult,
  type Topic,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type {
  DbClient,
  MessagePersistenceRepository,
  PartitionRepository,
  TransactionManager,
} from '@streamforge/database';
import type { MetricsPubSubRepository, PubSubService, MetricsService } from '@streamforge/redis';
import { TopicService } from '../topics/topic.service.js';
import {
  PartitionRouterService,
  computeChecksum,
  computePayloadSize,
} from './partition-router.service.js';

export interface PublishInput {
  topic: string;
  key?: string | null;
  partition?: number | null;
  payload: Record<string, unknown>;
  headers?: Record<string, unknown>;
  contentType?: string;
  eventTimestamp?: string;
  producerId?: string;
  correlationId?: string;
}

export interface BatchPublishInput {
  topic: string;
  messages: Array<{
    key?: string | null;
    partition?: number | null;
    payload: Record<string, unknown>;
    headers?: Record<string, unknown>;
    correlationId?: string;
  }>;
  atomic?: boolean;
}

export interface BatchPublishItemResult {
  index: number;
  status: 'success' | 'failure';
  result?: PublishedMessageResult;
  error?: string;
}

export class ProducerService {
  constructor(
    private readonly messagePersistenceRepository: MessagePersistenceRepository,
    private readonly partitionRepository: PartitionRepository,
    private readonly transactionManager: TransactionManager,
    private readonly partitionRouter: PartitionRouterService,
    private readonly topicService: TopicService,
    private readonly pubSubService: PubSubService,
    private readonly metricsPubSub: MetricsPubSubRepository,
    private readonly metricsService: MetricsService,
    private readonly logger: Logger,
  ) {}

  async publish(input: PublishInput): Promise<PublishedMessageResult> {
    const started = Date.now();
    const topic = await this.topicService.getTopicByName(input.topic);
    this.validatePayloadSize(input.payload, topic.maxMessageBytes);

    const partition = await this.partitionRouter.resolvePartition(
      topic.id,
      topic.partitionCount,
      input.key,
      input.partition,
    );

    const result = await this.transactionManager.runInTransaction((client) =>
      this.appendMessage(client, topic, partition, {
        key: input.key ?? null,
        payload: input.payload,
        headers: input.headers ?? {},
        contentType: input.contentType ?? 'application/json',
        producerId: input.producerId ?? null,
        correlationId: input.correlationId ?? null,
        eventTimestamp: input.eventTimestamp ? new Date(input.eventTimestamp) : null,
      }),
    );

    await this.emitPublishedEvent(topic, partition, result, input);

    this.metricsService.recordPublishLatency(Date.now() - started);

    this.logger.info(
      {
        topic: result.topic,
        partitionIndex: result.partitionIndex,
        offset: result.offset.toString(),
        messageId: result.messageId.toString(),
      },
      'Message published',
    );

    return result;
  }

  async publishBatch(input: BatchPublishInput): Promise<{
    topic: string;
    results: BatchPublishItemResult[];
    successCount: number;
    failureCount: number;
  }> {
    const topic = await this.topicService.getTopicByName(input.topic);
    const atomic = input.atomic ?? true;

    if (input.messages.length > LIMITS.MAX_BATCH_SIZE) {
      throw new UnprocessableError(
        ErrorCode.BATCH_TOO_LARGE,
        `Batch size ${input.messages.length} exceeds limit ${LIMITS.MAX_BATCH_SIZE}`,
      );
    }

    const totalBytes = input.messages.reduce(
      (sum, message) => sum + computePayloadSize(message.payload),
      0,
    );

    if (totalBytes > LIMITS.MAX_BATCH_BYTES) {
      throw new UnprocessableError(
        ErrorCode.BATCH_TOO_LARGE,
        `Batch total bytes ${totalBytes} exceeds limit ${LIMITS.MAX_BATCH_BYTES}`,
      );
    }

    if (atomic) {
      const publishedResults: PublishedMessageResult[] = [];

      await this.transactionManager.runInTransaction(async (client) => {
        for (const message of input.messages) {
          this.validatePayloadSize(message.payload, topic.maxMessageBytes);
          const partition = await this.partitionRouter.resolvePartition(
            topic.id,
            topic.partitionCount,
            message.key,
            message.partition,
          );
          const published = await this.appendMessage(client, topic, partition, {
            key: message.key ?? null,
            payload: message.payload,
            headers: message.headers ?? {},
            contentType: 'application/json',
            producerId: null,
            correlationId: message.correlationId ?? null,
            eventTimestamp: null,
          });
          publishedResults.push(published);
        }
      });

      for (let index = 0; index < publishedResults.length; index++) {
        const result = publishedResults[index]!;
        const message = input.messages[index]!;
        const partition = await this.partitionRepository.findByTopicAndIndex(
          topic.id,
          result.partitionIndex,
        );
        if (partition) {
          await this.emitPublishedEvent(topic, partition, result, {
            topic: topic.name,
            key: message.key,
            payload: message.payload,
            headers: message.headers ?? {},
            correlationId: message.correlationId,
          });
        }
      }

      const results: BatchPublishItemResult[] = publishedResults.map((result, index) => ({
        index,
        status: 'success' as const,
        result,
      }));

      return {
        topic: topic.name,
        results,
        successCount: results.length,
        failureCount: 0,
      };
    }

    const results: BatchPublishItemResult[] = [];
    let successCount = 0;
    let failureCount = 0;

    for (let index = 0; index < input.messages.length; index++) {
      const message = input.messages[index]!;
      try {
        const published = await this.publish({
          topic: input.topic,
          key: message.key,
          partition: message.partition,
          payload: message.payload,
          headers: message.headers,
          correlationId: message.correlationId,
        });
        results.push({ index, status: 'success', result: published });
        successCount++;
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : 'Unknown error';
        results.push({ index, status: 'failure', error: errorMessage });
        failureCount++;
      }
    }

    return { topic: topic.name, results, successCount, failureCount };
  }

  private validatePayloadSize(payload: Record<string, unknown>, maxBytes: number): void {
    const sizeBytes = computePayloadSize(payload);
    if (sizeBytes > maxBytes) {
      throw new UnprocessableError(
        ErrorCode.MESSAGE_TOO_LARGE,
        `Message size ${sizeBytes} exceeds topic limit ${maxBytes}`,
      );
    }
  }

  private async appendMessage(
    client: DbClient,
    topic: Topic,
    partition: Awaited<ReturnType<PartitionRouterService['resolvePartition']>>,
    message: {
      key: string | null;
      payload: Record<string, unknown>;
      headers: Record<string, unknown>;
      contentType: string;
      producerId: string | null;
      correlationId: string | null;
      eventTimestamp: Date | null;
    },
  ): Promise<PublishedMessageResult> {
    const sizeBytes = computePayloadSize(message.payload);
    const checksum = computeChecksum(message.payload);

    const appendResult = await this.messagePersistenceRepository.appendAtomic(
      {
        topicId: topic.id,
        partitionId: partition.id,
        messageKey: message.key,
        payload: message.payload,
        headers: message.headers,
        contentType: message.contentType,
        producerId: message.producerId,
        correlationId: message.correlationId,
        eventTimestamp: message.eventTimestamp,
        sizeBytes,
        checksum,
      },
      client,
    );

    return {
      topic: topic.name,
      partitionId: partition.id,
      partitionIndex: partition.partitionIndex,
      offset: appendResult.offset,
      messageId: appendResult.messageId,
      ingestedAt: appendResult.ingestedAt,
      sizeBytes,
      checksum,
    };
  }

  private async emitPublishedEvent(
    topic: Topic,
    partition: { id: string; partitionIndex: number },
    result: PublishedMessageResult,
    input: PublishInput,
  ): Promise<void> {
    const event: MessagePublishedEvent = {
      type: 'MessagePublished',
      topic: topic.name,
      topicId: topic.id,
      partitionId: partition.id,
      partitionIndex: partition.partitionIndex,
      offset: result.offset.toString(),
      messageId: result.messageId.toString(),
      sizeBytes: result.sizeBytes,
      producerId: input.producerId ?? null,
      ingestedAt: result.ingestedAt.toISOString(),
    };

    try {
      await this.pubSubService.deliverMessage({
        topic: topic.name,
        topicId: topic.id,
        partitionId: partition.id,
        partitionIndex: partition.partitionIndex,
        offset: result.offset,
        messageId: result.messageId,
        key: input.key ?? null,
        payload: input.payload,
        headers: input.headers ?? {},
        contentType: input.contentType ?? 'application/json',
        correlationId: input.correlationId ?? null,
        ingestedAt: result.ingestedAt,
      });
      await this.metricsPubSub.publishMessagePublished(event);
    } catch (error) {
      this.logger.warn({ err: error, topic: topic.name }, 'Failed to publish message to Redis');
    }
  }
}
