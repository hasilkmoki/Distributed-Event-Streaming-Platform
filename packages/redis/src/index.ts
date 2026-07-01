import type Redis from 'ioredis';
import { createRedisClient as createClient, type RedisClientOptions } from './client/redis-client.js';
export {
  RedisConnectionManager,
  type RedisConnectionStats,
} from './client/connection-manager.js';
export {
  createRedisClient as createRedisClientInternal,
  createRedisSubscriber,
  type RedisClientOptions,
} from './client/redis-client.js';
export {
  RedisError,
  RedisConnectionError,
  RedisOperationError,
  wrapRedisError,
} from './errors/redis.errors.js';
export {
  PubSubService,
  MetricsPubSubRepository,
  type DeliverMessageInput,
  type TopicMessageHandler,
} from './pubsub/pubsub.service.js';
export { CacheService, type CacheStats } from './cache/cache.service.js';
export { MetricsService } from './metrics/metrics.service.js';
export {
  HealthCheckService,
  type HealthCheckResult,
  type PostgresHealthCheck,
} from './health/health-check.service.js';
export {
  SessionCacheRepository,
  AssignmentCacheRepository,
  OffsetCacheRepository,
  RetryCacheRepository,
  DlqCacheRepository,
  type CachedAssignment,
  type CachedCommittedOffset,
  type CachedRetrySchedule,
} from './repositories/cache.repositories.js';

/** Backward-compatible factory for a standalone command client. */
export function createRedisClient(options: RedisClientOptions): Redis {
  return createClient(options.url, options);
}

export type { Redis };
