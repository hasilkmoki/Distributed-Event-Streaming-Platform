import type { Server as HttpServer } from 'node:http';
import { REDIS_CHANNELS, type LiveStreamEvent } from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type { MonitoringService } from '@streamforge/modules';
import type { RedisConnectionManager } from '@streamforge/redis';
import { Server } from 'socket.io';
import {
  toPlatformMetricsResponseDTO,
  toSystemStatusResponseDTO,
} from '../mappers/monitoring.mapper.js';

export class WebSocketHub {
  private io: Server | null = null;
  private metricsInterval: NodeJS.Timeout | null = null;
  private running = false;

  constructor(
    private readonly redis: RedisConnectionManager,
    private readonly monitoringService: MonitoringService,
    private readonly logger: Logger,
    private readonly broadcastIntervalMs: number,
    private readonly corsOrigin: string,
  ) {}

  attach(httpServer: HttpServer): Server {
    this.io = new Server(httpServer, {
      cors: {
        origin: this.corsOrigin,
        methods: ['GET', 'POST'],
      },
      path: '/socket.io',
    });

    this.io.on('connection', (socket) => {
      this.logger.info({ socketId: socket.id }, 'Dashboard client connected');
      socket.emit('connected', { timestamp: new Date().toISOString() });

      socket.on('disconnect', () => {
        this.logger.info({ socketId: socket.id }, 'Dashboard client disconnected');
      });
    });

    void this.subscribeToRedisEvents();
    this.startMetricsBroadcast();
    this.running = true;
    this.logger.info({ corsOrigin: this.corsOrigin }, 'WebSocket hub started');
    return this.io;
  }

  isRunning(): boolean {
    return this.running;
  }

  broadcastEvent(event: LiveStreamEvent): void {
    this.io?.emit('live:event', event);
  }

  async shutdown(): Promise<void> {
    if (this.metricsInterval) {
      clearInterval(this.metricsInterval);
      this.metricsInterval = null;
    }
    if (this.io) {
      await new Promise<void>((resolve) => {
        this.io!.close(() => resolve());
      });
      this.io = null;
    }
    this.running = false;
    this.logger.info('WebSocket hub stopped');
  }

  private startMetricsBroadcast(): void {
    this.metricsInterval = setInterval(() => {
      void this.broadcastMetricsUpdate();
    }, this.broadcastIntervalMs);
  }

  private async broadcastMetricsUpdate(): Promise<void> {
    try {
      const metricsSnapshot = await this.monitoringService.refreshMetricsCache();
      const statusSnapshot = await this.monitoringService.getSystemStatus(this.running);
      const metrics = toPlatformMetricsResponseDTO(metricsSnapshot);
      const status = toSystemStatusResponseDTO(statusSnapshot);
      this.broadcastEvent({
        type: 'MetricsUpdate',
        timestamp: new Date().toISOString(),
        payload: { metrics, status },
      });
      this.broadcastEvent({
        type: 'HealthUpdate',
        timestamp: new Date().toISOString(),
        payload: { status },
      });
    } catch (error) {
      this.logger.warn({ err: error }, 'Failed to broadcast metrics update');
    }
  }

  private async subscribeToRedisEvents(): Promise<void> {
    const subscriber = this.redis.getSubscriberClient();

    await subscriber.subscribe(REDIS_CHANNELS.MESSAGE_PUBLISHED);
    await subscriber.subscribe(REDIS_CHANNELS.OFFSET_COMMITTED);

    subscriber.on('message', (channel, message) => {
      try {
        const payload = JSON.parse(message) as Record<string, unknown>;
        if (channel === REDIS_CHANNELS.MESSAGE_PUBLISHED) {
          this.broadcastEvent({
            type: 'MessagePublished',
            timestamp: new Date().toISOString(),
            payload,
          });
        } else if (channel === REDIS_CHANNELS.OFFSET_COMMITTED) {
          this.broadcastEvent({
            type: 'OffsetCommitted',
            timestamp: new Date().toISOString(),
            payload,
          });
        }
      } catch (error) {
        this.logger.warn({ err: error, channel }, 'Failed to parse Redis pub/sub message');
      }
    });
  }
}
