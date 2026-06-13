import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { ConsumerService } from '@streamforge/modules';
import type {
  AcknowledgeMessageInput,
  ConsumeMessageQueryInput,
  RegisterConsumerInput,
  SubscribeConsumerInput,
} from '@streamforge/validation';
import { getValidated } from '../middleware/validate.middleware.js';
import {
  toConsumeMessageResponseDTO,
  toRegisterConsumerResponseDTO,
  toSubscribeConsumerResponseDTO,
} from '../mappers/consumer.mapper.js';
import { toAcknowledgeMessageResponseDTOFromCommit } from '../mappers/offset.mapper.js';

export class ConsumerController {
  constructor(private readonly consumerService: ConsumerService) {}

  registerConsumer = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<RegisterConsumerInput>(req);

    const result = await this.consumerService.registerConsumer({
      groupId: input.group_id,
      memberId: input.member_id,
      clientId: input.client_id,
      host: input.host,
      sessionTimeoutMs: input.session_timeout_ms,
      maxPollIntervalMs: input.max_poll_interval_ms,
    });

    const response: SuccessEnvelope<ReturnType<typeof toRegisterConsumerResponseDTO>> = {
      data: toRegisterConsumerResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(201).json(response);
  };

  subscribeConsumer = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<SubscribeConsumerInput>(req);

    const result = await this.consumerService.subscribeToTopics({
      groupId: input.group_id,
      memberId: input.member_id,
      topics: input.topics,
    });

    const response: SuccessEnvelope<ReturnType<typeof toSubscribeConsumerResponseDTO>> = {
      data: toSubscribeConsumerResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  consumeMessages = async (req: Request, res: Response): Promise<void> => {
    const query = getValidated<ConsumeMessageQueryInput>(req);

    const result = await this.consumerService.consumeMessages({
      groupId: query.group_id,
      memberId: query.member_id,
      maxRecords: query.max_records,
      maxBytes: query.max_bytes,
    });

    const response: SuccessEnvelope<ReturnType<typeof toConsumeMessageResponseDTO>> = {
      data: toConsumeMessageResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  acknowledgeMessages = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<AcknowledgeMessageInput>(req);

    const result = await this.consumerService.acknowledgeMessages({
      groupId: input.group_id,
      memberId: input.member_id,
      generationId: input.generation_id ? BigInt(input.generation_id) : undefined,
      offsets: input.offsets,
      metadata: input.metadata,
    });

    const response: SuccessEnvelope<ReturnType<typeof toAcknowledgeMessageResponseDTOFromCommit>> = {
      data: toAcknowledgeMessageResponseDTOFromCommit(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };
}
