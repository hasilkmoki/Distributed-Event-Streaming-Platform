import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { OffsetService } from '@streamforge/modules';
import type {
  CommitOffsetInput,
  ConsumerOffsetsQueryInput,
  ResetOffsetInput,
} from '@streamforge/validation';
import { getValidated } from '../middleware/validate.middleware.js';
import {
  toCommitOffsetResponseDTO,
  toConsumerOffsetsResponseDTO,
  toRecoveryPositionsResponseDTO,
  toResetOffsetResponseDTO,
} from '../mappers/offset.mapper.js';

export class OffsetController {
  constructor(private readonly offsetService: OffsetService) {}

  commitOffsets = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<CommitOffsetInput>(req);

    const result = await this.offsetService.commitOffsets({
      groupId: input.group_id,
      memberId: input.member_id,
      offsets: input.offsets.map((entry) => ({
        topic: entry.topic,
        partitionIndex: entry.partition_index,
        offset: entry.offset,
      })),
      metadata: input.metadata,
      reason: 'explicit_commit',
    });

    const response: SuccessEnvelope<ReturnType<typeof toCommitOffsetResponseDTO>> = {
      data: toCommitOffsetResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  resetOffsets = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<ResetOffsetInput>(req);

    const result = await this.offsetService.resetOffsets({
      groupId: input.group_id,
      requestedBy: input.requested_by,
      reason: input.reason,
      partitions: input.partitions.map((entry) => ({
        topic: entry.topic,
        partitionIndex: entry.partition_index,
        resetTo: entry.reset_to,
        offset: entry.offset,
      })),
    });

    const response: SuccessEnvelope<ReturnType<typeof toResetOffsetResponseDTO>> = {
      data: toResetOffsetResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  getConsumerOffsets = async (req: Request, res: Response): Promise<void> => {
    const consumerId = Array.isArray(req.params.consumerId)
      ? req.params.consumerId[0]
      : req.params.consumerId;

    if (!consumerId) {
      res.status(400).json({
        error: {
          code: 'VALIDATION_ERROR',
          message: 'consumerId is required',
          details: [],
          request_id: req.requestId,
          timestamp: new Date().toISOString(),
        },
      });
      return;
    }

    const query = getValidated<ConsumerOffsetsQueryInput>(req);

    const result = await this.offsetService.getConsumerOffsets(query.group_id, consumerId);

    const response: SuccessEnvelope<ReturnType<typeof toConsumerOffsetsResponseDTO>> = {
      data: toConsumerOffsetsResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  getRecoveryPositions = async (req: Request, res: Response): Promise<void> => {
    const consumerId = Array.isArray(req.params.consumerId)
      ? req.params.consumerId[0]
      : req.params.consumerId;

    if (!consumerId) {
      res.status(400).json({
        error: {
          code: 'VALIDATION_ERROR',
          message: 'consumerId is required',
          details: [],
          request_id: req.requestId,
          timestamp: new Date().toISOString(),
        },
      });
      return;
    }

    const query = getValidated<ConsumerOffsetsQueryInput>(req);

    const result = await this.offsetService.getRecoveryPositions(query.group_id, consumerId);

    const response: SuccessEnvelope<ReturnType<typeof toRecoveryPositionsResponseDTO>> = {
      data: toRecoveryPositionsResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };
}
