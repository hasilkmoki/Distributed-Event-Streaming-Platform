import {
  ConflictError,
  ErrorCode,
  LIMITS,
  NotFoundError,
  type Partition,
  type Topic,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type { CreateTopicInput, ListTopicsOptions, TopicRepository } from '@streamforge/database';
import type { PartitionRepository } from '@streamforge/database';
import type { CacheService } from '@streamforge/redis';

export interface CreateTopicServiceInput {
  name: string;
  description?: string;
  partitionCount: number;
  replicationFactor?: number;
  retentionDays?: number;
  maxMessageBytes?: number;
  retryMaxAttempts?: number;
  retryBaseBackoffMs?: number;
  retryMaxBackoffMs?: number;
  cleanupPolicy?: string;
}

export interface CreateTopicResult {
  topic: Topic;
  partitions: Partition[];
}

export class TopicService {
  constructor(
    private readonly topicRepository: TopicRepository,
    private readonly partitionRepository: PartitionRepository,
    private readonly cacheService: CacheService,
    private readonly logger: Logger,
  ) {}

  async createTopic(input: CreateTopicServiceInput): Promise<CreateTopicResult> {
    const exists = await this.topicRepository.existsByName(input.name);
    if (exists) {
      throw new ConflictError(ErrorCode.TOPIC_ALREADY_EXISTS, `Topic '${input.name}' already exists`);
    }

    const repoInput: CreateTopicInput = {
      name: input.name,
      description: input.description,
      partitionCount: input.partitionCount,
      replicationFactor: input.replicationFactor ?? 1,
      retentionDays: input.retentionDays ?? LIMITS.DEFAULT_RETENTION_DAYS,
      maxMessageBytes: input.maxMessageBytes ?? LIMITS.DEFAULT_MAX_MESSAGE_BYTES,
      retryMaxAttempts: input.retryMaxAttempts ?? LIMITS.DEFAULT_RETRY_MAX_ATTEMPTS,
      retryBaseBackoffMs: input.retryBaseBackoffMs ?? LIMITS.DEFAULT_RETRY_BASE_BACKOFF_MS,
      retryMaxBackoffMs: input.retryMaxBackoffMs ?? LIMITS.DEFAULT_RETRY_MAX_BACKOFF_MS,
      cleanupPolicy: input.cleanupPolicy ?? 'delete',
    };

    const result = await this.topicRepository.create(repoInput);
    await this.cacheService.setTopicByName(result.topic);

    this.logger.info(
      {
        topic: result.topic.name,
        topicId: result.topic.id,
        partitionCount: result.partitions.length,
      },
      'Topic created',
    );

    return result;
  }

  async listTopics(options: ListTopicsOptions) {
    return this.topicRepository.list(options);
  }

  async getTopicByName(name: string): Promise<Topic> {
    return this.cacheService.getOrSetTopicByName(name, async () => {
      const topic = await this.topicRepository.findByName(name);
      if (!topic || !topic.isActive) {
        throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, `Topic '${name}' not found`);
      }
      return topic;
    });
  }

  async getPartitionsForTopic(topicId: string): Promise<Partition[]> {
    return this.cacheService.getOrSetPartitionsByTopic(topicId, () =>
      this.partitionRepository.findByTopicId(topicId),
    );
  }
}
