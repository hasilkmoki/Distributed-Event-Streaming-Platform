import type { Request, Response } from 'express';
import type { SuccessEnvelope } from '@streamforge/dto';
import type { MonitoringService } from '@streamforge/modules';
import {
  toConsumerMetricsResponseDTO,
  toPlatformMetricsResponseDTO,
  toSystemStatusResponseDTO,
  toTopicMetricsResponseDTO,
} from '../mappers/monitoring.mapper.js';

export class MonitoringController {
  constructor(
    private readonly monitoringService: MonitoringService,
    private readonly getWebsocketStatus: () => boolean,
  ) {}

  getMetrics = async (req: Request, res: Response): Promise<void> => {
    const metrics = await this.monitoringService.getPlatformMetrics();
    const response: SuccessEnvelope<ReturnType<typeof toPlatformMetricsResponseDTO>> = {
      data: toPlatformMetricsResponseDTO(metrics),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };
    res.status(200).json(response);
  };

  getHealth = async (req: Request, res: Response): Promise<void> => {
    const health = await this.monitoringService.getHealthCheck();
    res.status(health.status === 'down' ? 503 : 200).json({
      ...health,
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    });
  };

  getSystemStatus = async (req: Request, res: Response): Promise<void> => {
    const status = await this.monitoringService.getSystemStatus(this.getWebsocketStatus());
    const response: SuccessEnvelope<ReturnType<typeof toSystemStatusResponseDTO>> = {
      data: toSystemStatusResponseDTO(status),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };
    res.status(status.status === 'down' ? 503 : 200).json(response);
  };

  getTopicMetrics = async (req: Request, res: Response): Promise<void> => {
    const topics = await this.monitoringService.getTopicMetrics();
    const response: SuccessEnvelope<ReturnType<typeof toTopicMetricsResponseDTO>> = {
      data: toTopicMetricsResponseDTO(topics),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };
    res.status(200).json(response);
  };

  getConsumerMetrics = async (req: Request, res: Response): Promise<void> => {
    const groups = await this.monitoringService.getConsumerGroupMetrics();
    const response: SuccessEnvelope<ReturnType<typeof toConsumerMetricsResponseDTO>> = {
      data: toConsumerMetricsResponseDTO(groups),
      meta: { request_id: req.requestId, timestamp: new Date().toISOString() },
    };
    res.status(200).json(response);
  };
}
