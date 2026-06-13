import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { ConsumerGroupService } from '@streamforge/modules';
import type {
  CreateConsumerGroupInput,
  JoinGroupInput,
  LeaveGroupInput,
} from '@streamforge/validation';
import { getValidated } from '../middleware/validate.middleware.js';
import {
  toCreateConsumerGroupResponseDTO,
  toGroupStatusResponseDTO,
  toJoinGroupResponseDTO,
  toLeaveGroupResponseDTO,
} from '../mappers/consumer-group.mapper.js';

export class ConsumerGroupController {
  constructor(private readonly consumerGroupService: ConsumerGroupService) {}

  createGroup = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<CreateConsumerGroupInput>(req);

    const result = await this.consumerGroupService.createGroup({
      groupId: input.group_id,
      description: input.description,
      sessionTimeoutMs: input.session_timeout_ms,
      maxPollIntervalMs: input.max_poll_interval_ms,
      assignmentStrategy: input.assignment_strategy,
    });

    const response: SuccessEnvelope<ReturnType<typeof toCreateConsumerGroupResponseDTO>> = {
      data: toCreateConsumerGroupResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(201).json(response);
  };

  joinGroup = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<JoinGroupInput>(req);

    const result = await this.consumerGroupService.joinGroup({
      groupId: input.group_id,
      memberId: input.member_id,
      topics: input.topics,
      clientId: input.client_id,
      host: input.host,
    });

    const response: SuccessEnvelope<ReturnType<typeof toJoinGroupResponseDTO>> = {
      data: toJoinGroupResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  leaveGroup = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<LeaveGroupInput>(req);

    const result = await this.consumerGroupService.leaveGroup({
      groupId: input.group_id,
      memberId: input.member_id,
    });

    const response: SuccessEnvelope<ReturnType<typeof toLeaveGroupResponseDTO>> = {
      data: toLeaveGroupResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  getGroupStatus = async (req: Request, res: Response): Promise<void> => {
    const groupId = Array.isArray(req.params.id) ? req.params.id[0] : req.params.id;
    if (!groupId) {
      res.status(400).json({
        error: {
          code: 'VALIDATION_ERROR',
          message: 'Group id is required',
          details: [],
          request_id: req.requestId,
          timestamp: new Date().toISOString(),
        },
      });
      return;
    }

    const result = await this.consumerGroupService.getGroupStatus(groupId);

    const response: SuccessEnvelope<ReturnType<typeof toGroupStatusResponseDTO>> = {
      data: toGroupStatusResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };
}
