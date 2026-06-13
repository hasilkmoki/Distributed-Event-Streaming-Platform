import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { RetryService } from '@streamforge/modules';
import type { RetryMessageInput, RetryStatusQueryInput } from '@streamforge/validation';
import { getValidated } from '../middleware/validate.middleware.js';
import {
  toRetryMessageResponseDTO,
  toRetryStatusResponseDTO,
} from '../mappers/retry-dlq.mapper.js';

export class RetryController {
  constructor(private readonly retryService: RetryService) {}

  scheduleRetry = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<RetryMessageInput>(req);

    const result = await this.retryService.scheduleRetry({
      groupId: input.group_id,
      memberId: input.member_id,
      topic: input.topic,
      partitionIndex: input.partition_index,
      offset: input.offset,
      failureReason: input.failure_reason,
      generationId: input.generation_id ? BigInt(input.generation_id) : undefined,
    });

    const response: SuccessEnvelope<ReturnType<typeof toRetryMessageResponseDTO>> = {
      data: toRetryMessageResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  getRetryStatus = async (req: Request, res: Response): Promise<void> => {
    const query = getValidated<RetryStatusQueryInput>(req);

    const result = await this.retryService.getRetryStatus(
      query.group_id,
      query.member_id,
      query.topic,
    );

    const response: SuccessEnvelope<ReturnType<typeof toRetryStatusResponseDTO>> = {
      data: toRetryStatusResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };
}
