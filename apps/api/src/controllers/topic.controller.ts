import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { TopicService } from '@streamforge/modules';
import type { CreateTopicInput, ListTopicsQueryInput } from '@streamforge/validation';
import { getValidated } from '../middleware/validate.middleware.js';
import { toTopicResponseDTO } from '../mappers/response.mapper.js';

export class TopicController {
  constructor(private readonly topicService: TopicService) {}

  createTopic = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<CreateTopicInput>(req);

    const result = await this.topicService.createTopic({
      name: input.name,
      description: input.description,
      partitionCount: input.partition_count,
      replicationFactor: input.replication_factor,
      retentionDays: input.retention_days,
      maxMessageBytes: input.max_message_bytes,
      retryMaxAttempts: input.retry_max_attempts,
      retryBaseBackoffMs: input.retry_base_backoff_ms,
      retryMaxBackoffMs: input.retry_max_backoff_ms,
      cleanupPolicy: input.cleanup_policy,
    });

    const response: SuccessEnvelope<ReturnType<typeof toTopicResponseDTO>> = {
      data: toTopicResponseDTO(result.topic, result.partitions),
      meta: {
        request_id: req.requestId,
        timestamp: new Date().toISOString(),
      },
    };

    res.status(201).json(response);
  };

  listTopics = async (req: Request, res: Response): Promise<void> => {
    const query = getValidated<ListTopicsQueryInput>(req);

    const result = await this.topicService.listTopics({
      limit: query.limit,
      cursor: query.cursor,
      isActive: query.is_active,
      namePrefix: query.name_prefix,
    });

    const response: SuccessEnvelope<{ topics: ReturnType<typeof toTopicResponseDTO>[] }> = {
      data: {
        topics: result.topics.map((topic) => toTopicResponseDTO(topic)),
      },
      meta: {
        request_id: req.requestId,
        timestamp: new Date().toISOString(),
        next_cursor: result.nextCursor,
        has_more: result.hasMore,
        total_count: result.totalCount,
      },
    };

    res.status(200).json(response);
  };
}
