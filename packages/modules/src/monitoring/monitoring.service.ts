import type { PlatformMetricsSnapshot } from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type {
  ConsumerGroupMetricRow,
  MonitoringRepository,
  TopicMetricRow,
} from '@streamforge/database';
import type { DatabaseConnectionManager } from '@streamforge/database';
import type { CacheService, HealthCheckService, MetricsService, RedisConnectionManager } from '@streamforge/redis';

export interface SystemStatusResult {
  status: 'operational' | 'degraded' | 'down';
  uptimeSeconds: number;
  startedAt: string;
  postgres: { healthy: boolean; latencyMs: number };
  redis: { healthy: boolean; latencyMs: number };
  services: {
    api: 'up' | 'down';
    websocket: 'up' | 'down';
  };
  counts: {
    activeTopics: number;
    activeConsumerGroups: number;
    activeConsumers: number;
    retryPending: number;
    dlqPending: number;
  };
  lag: {
    totalLag: string;
    partitionsLagging: number;
  };
  timestamp: string;
}

export class MonitoringService {
  private readonly startedAt = new Date();

  constructor(
    private readonly monitoringRepository: MonitoringRepository,
    private readonly metricsService: MetricsService,
    private readonly cacheService: CacheService,
    private readonly healthCheckService: HealthCheckService,
    private readonly database: DatabaseConnectionManager,
    private readonly redis: RedisConnectionManager,
    private readonly logger: Logger,
  ) {}

  getUptimeSeconds(): number {
    return Math.floor((Date.now() - this.startedAt.getTime()) / 1000);
  }

  async getPlatformMetrics(): Promise<PlatformMetricsSnapshot> {
    const [counts, cacheStats] = await Promise.all([
      this.monitoringRepository.getPlatformCounts(),
      this.cacheService.getCacheStats(),
    ]);

    const runtime = await this.metricsService.getSnapshot(
      cacheStats.hitRate,
      cacheStats.hits,
      cacheStats.misses,
    );

    return {
      throughput: {
        messagesPerSecond: runtime.messagesPerSecond,
        messagesPublishedTotal: Math.max(runtime.messagesPublishedTotal, counts.messagesPublishedTotal),
        messagesConsumedTotal: runtime.messagesConsumedTotal,
      },
      latency: {
        publishMs: runtime.publishLatencyMs,
        consumeMs: runtime.consumeLatencyMs,
        apiResponseMs: runtime.apiResponseTimeMs,
      },
      entities: {
        activeTopics: counts.activeTopics,
        activeConsumerGroups: counts.activeConsumerGroups,
        activeConsumers: runtime.activeConsumers,
      },
      queues: {
        retryPending: counts.retryPending,
        dlqPending: counts.dlqPending,
      },
      lag: {
        totalLag: counts.totalLag.toString(),
        partitionsLagging: counts.partitionsLagging,
      },
      cache: {
        hitRate: cacheStats.hitRate,
        hits: cacheStats.hits,
        misses: cacheStats.misses,
      },
      uptimeSeconds: this.getUptimeSeconds(),
      updatedAt: new Date().toISOString(),
    };
  }

  async getSystemStatus(websocketUp = true): Promise<SystemStatusResult> {
    const [postgresHealth, redisHealth, counts] = await Promise.all([
      this.database.healthCheck(),
      this.redis.healthCheck(),
      this.monitoringRepository.getPlatformCounts(),
    ]);

    const postgresHealthy = postgresHealth.healthy;
    const redisHealthy = redisHealth.healthy;
    const status =
      postgresHealthy && redisHealthy ? 'operational' : postgresHealthy || redisHealthy ? 'degraded' : 'down';

    return {
      status,
      uptimeSeconds: this.getUptimeSeconds(),
      startedAt: this.startedAt.toISOString(),
      postgres: { healthy: postgresHealthy, latencyMs: postgresHealth.latencyMs },
      redis: { healthy: redisHealthy, latencyMs: redisHealth.latencyMs },
      services: {
        api: 'up',
        websocket: websocketUp ? 'up' : 'down',
      },
      counts: {
        activeTopics: counts.activeTopics,
        activeConsumerGroups: counts.activeConsumerGroups,
        activeConsumers: counts.activeConsumers,
        retryPending: counts.retryPending,
        dlqPending: counts.dlqPending,
      },
      lag: {
        totalLag: counts.totalLag.toString(),
        partitionsLagging: counts.partitionsLagging,
      },
      timestamp: new Date().toISOString(),
    };
  }

  async getTopicMetrics(): Promise<TopicMetricRow[]> {
    return this.monitoringRepository.getTopicMetrics();
  }

  async getConsumerGroupMetrics(): Promise<ConsumerGroupMetricRow[]> {
    return this.monitoringRepository.getConsumerGroupMetrics();
  }

  async getHealthCheck() {
    const postgresHealth = await this.database.healthCheck();
    return this.healthCheckService.check(postgresHealth);
  }

  async refreshMetricsCache(): Promise<PlatformMetricsSnapshot> {
    const metrics = await this.getPlatformMetrics();
    await this.cacheService.persistCacheStats();
    this.logger.debug({ metrics }, 'Platform metrics refreshed');
    return metrics;
  }
}
