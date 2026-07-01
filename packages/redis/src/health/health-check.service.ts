import type { SystemMetricsSnapshot } from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type { CacheService } from '../cache/cache.service.js';
import type { RedisConnectionManager } from '../client/connection-manager.js';
import type { MetricsService } from '../metrics/metrics.service.js';

export interface PostgresHealthCheck {
  healthy: boolean;
  latencyMs: number;
  pool: {
    totalCount: number;
    idleCount: number;
    waitingCount: number;
  };
}

export interface HealthCheckResult {
  status: 'ok' | 'degraded' | 'down';
  postgres: PostgresHealthCheck;
  redis: {
    healthy: boolean;
    latencyMs: number;
    stats: ReturnType<RedisConnectionManager['getStats']>;
  };
  metrics: SystemMetricsSnapshot | null;
  timestamp: string;
}

export class HealthCheckService {
  constructor(
    private readonly redisConnectionManager: RedisConnectionManager,
    private readonly cacheService: CacheService,
    private readonly metricsService: MetricsService,
    private readonly logger: Logger,
  ) {}

  async check(postgresHealth: PostgresHealthCheck): Promise<HealthCheckResult> {
    const [redisHealth, cacheStats] = await Promise.all([
      this.redisConnectionManager.healthCheck(),
      this.cacheService.getCacheStats(),
    ]);

    let metrics: SystemMetricsSnapshot | null = null;
    try {
      metrics = await this.metricsService.getSnapshot(
        cacheStats.hitRate,
        cacheStats.hits,
        cacheStats.misses,
      );
      await this.cacheService.persistCacheStats();
    } catch (error) {
      this.logger.warn({ err: error }, 'Failed to collect system metrics during health check');
      metrics = await this.metricsService.getPersistedSnapshot();
    }

    const postgresHealthy = postgresHealth.healthy;
    const redisHealthy = redisHealth.healthy;
    const status = postgresHealthy && redisHealthy ? 'ok' : postgresHealthy || redisHealthy ? 'degraded' : 'down';

    return {
      status,
      postgres: postgresHealth,
      redis: {
        healthy: redisHealth.healthy,
        latencyMs: redisHealth.latencyMs,
        stats: redisHealth.stats,
      },
      metrics,
      timestamp: new Date().toISOString(),
    };
  }
}
