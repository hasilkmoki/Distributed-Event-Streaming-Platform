import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { ProducerService } from '@streamforge/modules';
import type { BatchPublishMessageInput, PublishMessageInput } from '@streamforge/validation';
import { getValidated } from '../middleware/validate.middleware.js';
import { toBatchPublishResultDTO, toPublishResultDTO } from '../mappers/response.mapper.js';

export class ProducerController {
  constructor(private readonly producerService: ProducerService) {}

  publishMessage = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<PublishMessageInput>(req);

    const result = await this.producerService.publish({
      topic: input.topic,
      key: input.key,
      partition: input.partition,
      payload: input.payload,
      headers: input.headers,
      contentType: input.content_type,
      eventTimestamp: input.event_timestamp,
      producerId: input.producer_id,
      correlationId: input.correlation_id,
    });

    const response: SuccessEnvelope<ReturnType<typeof toPublishResultDTO>> = {
      data: toPublishResultDTO(result),
      meta: {
        request_id: req.requestId,
        timestamp: new Date().toISOString(),
      },
    };

    res.status(201).json(response);
  };

  batchPublishMessages = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<BatchPublishMessageInput>(req);

    const result = await this.producerService.publishBatch({
      topic: input.topic,
      messages: input.messages.map((message) => ({
        key: message.key,
        partition: message.partition,
        payload: message.payload,
        headers: message.headers,
        correlationId: message.correlation_id,
      })),
      atomic: input.atomic,
    });

    const response: SuccessEnvelope<ReturnType<typeof toBatchPublishResultDTO>> = {
      data: toBatchPublishResultDTO(
        result.topic,
        result.results,
        result.successCount,
        result.failureCount,
      ),
      meta: {
        request_id: req.requestId,
        timestamp: new Date().toISOString(),
      },
    };

    res.status(201).json(response);
  };
}
