import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { DlqService } from '@streamforge/modules';
import type { ListDlqQueryInput, ReprocessDlqMessageInput } from '@streamforge/validation';
import { getValidated } from '../middleware/validate.middleware.js';
import {
  toDeleteDlqResponseDTO,
  toListDlqResponseDTO,
  toReprocessDlqResponseDTO,
} from '../mappers/retry-dlq.mapper.js';

export class DlqController {
  constructor(private readonly dlqService: DlqService) {}

  listDlqMessages = async (req: Request, res: Response): Promise<void> => {
    const query = getValidated<ListDlqQueryInput>(req);

    const result = await this.dlqService.listDlqMessages({
      groupId: query.group_id,
      topic: query.topic,
      status: query.status ? [query.status] : undefined,
      limit: query.limit,
      cursor: query.cursor,
    });

    const response: SuccessEnvelope<ReturnType<typeof toListDlqResponseDTO>> = {
      data: toListDlqResponseDTO(result),
      meta: {
        request_id: req.requestId,
        timestamp: new Date().toISOString(),
        next_cursor: result.nextCursor,
        has_more: result.hasMore,
      },
    };

    res.status(200).json(response);
  };

  reprocessMessage = async (req: Request, res: Response): Promise<void> => {
    const input = getValidated<ReprocessDlqMessageInput>(req);

    const result = await this.dlqService.reprocessMessage({
      dlqId: input.dlq_id,
      requestedBy: input.requested_by,
      targetTopic: input.target_topic,
      preserveHeaders: input.preserve_headers,
    });

    const response: SuccessEnvelope<ReturnType<typeof toReprocessDlqResponseDTO>> = {
      data: toReprocessDlqResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };

  deleteMessage = async (req: Request, res: Response): Promise<void> => {
    const dlqId = Array.isArray(req.params.id) ? req.params.id[0] : req.params.id;

    if (!dlqId) {
      res.status(400).json({
        error: {
          code: 'VALIDATION_ERROR',
          message: 'DLQ message id is required',
          details: [],
          request_id: req.requestId,
          timestamp: new Date().toISOString(),
        },
      });
      return;
    }

    const result = await this.dlqService.deleteMessage(dlqId);

    const response: SuccessEnvelope<ReturnType<typeof toDeleteDlqResponseDTO>> = {
      data: toDeleteDlqResponseDTO(result),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };

    res.status(200).json(response);
  };
}
