import Redis from 'ioredis';
import type { MessagePublishedEvent, OffsetCommittedEvent } from '@streamforge/core';
import { REDIS_CHANNELS, REDIS_KEYS } from '@streamforge/core';
import type { PartitionAssignment } from '@streamforge/core';

export interface RedisClientOptions {
  url: string;
  keyPrefix: string;
}

export function createRedisClient(options: RedisClientOptions): Redis {
  return new Redis(options.url, {
    keyPrefix: options.keyPrefix,
    maxRetriesPerRequest: 3,
    lazyConnect: true,
  });
}

export interface CachedAssignment {
  generationId: string;
  assignments: PartitionAssignment[];
  cachedAt: string;
}

export class SessionCacheRepository {
  constructor(private readonly redis: Redis) {}

  async refreshMemberSession(memberUuid: string, ttlSeconds: number): Promise<void> {
    await this.redis.setex(REDIS_KEYS.memberSession(memberUuid), ttlSeconds, Date.now().toString());
  }

  async isMemberAlive(memberUuid: string): Promise<boolean> {
    const result = await this.redis.get(REDIS_KEYS.memberSession(memberUuid));
    return result !== null;
  }

  async removeMemberSession(memberUuid: string): Promise<void> {
    await this.redis.del(REDIS_KEYS.memberSession(memberUuid));
  }
}

export class AssignmentCacheRepository {
  constructor(private readonly redis: Redis) {}

  async setAssignment(
    groupId: string,
    memberId: string,
    data: CachedAssignment,
    ttlSeconds: number,
  ): Promise<void> {
    await this.redis.setex(
      REDIS_KEYS.assignment(groupId, memberId),
      ttlSeconds,
      JSON.stringify(data, (_key, value) =>
        typeof value === 'bigint' ? value.toString() : value,
      ),
    );
  }

  async getAssignment(groupId: string, memberId: string): Promise<CachedAssignment | null> {
    const raw = await this.redis.get(REDIS_KEYS.assignment(groupId, memberId));
    if (!raw) return null;
    return JSON.parse(raw) as CachedAssignment;
  }

  async invalidateAssignment(groupId: string, memberId: string): Promise<void> {
    await this.redis.del(REDIS_KEYS.assignment(groupId, memberId));
  }
}

export interface CachedCommittedOffset {
  partitionId: string;
  committedOffset: string;
  updatedAt: string;
}

export class OffsetCacheRepository {
  constructor(private readonly redis: Redis) {}

  async setCommittedOffset(
    groupId: string,
    partitionId: string,
    offset: bigint,
    ttlSeconds: number,
  ): Promise<void> {
    const payload: CachedCommittedOffset = {
      partitionId,
      committedOffset: offset.toString(),
      updatedAt: new Date().toISOString(),
    };
    await this.redis.setex(
      REDIS_KEYS.committedOffset(groupId, partitionId),
      ttlSeconds,
      JSON.stringify(payload),
    );
  }

  async getCommittedOffset(groupId: string, partitionId: string): Promise<bigint | null> {
    const raw = await this.redis.get(REDIS_KEYS.committedOffset(groupId, partitionId));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as CachedCommittedOffset;
    return BigInt(parsed.committedOffset);
  }

  async setRecoverySnapshot(
    groupId: string,
    memberId: string,
    positions: Array<{ topic: string; partitionIndex: number; nextFetchOffset: string }>,
    ttlSeconds: number,
  ): Promise<void> {
    await this.redis.setex(
      REDIS_KEYS.consumerRecovery(groupId, memberId),
      ttlSeconds,
      JSON.stringify({ positions, cachedAt: new Date().toISOString() }),
    );
  }

  async getRecoverySnapshot(
    groupId: string,
    memberId: string,
  ): Promise<Array<{ topic: string; partitionIndex: number; nextFetchOffset: string }> | null> {
    const raw = await this.redis.get(REDIS_KEYS.consumerRecovery(groupId, memberId));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as {
      positions: Array<{ topic: string; partitionIndex: number; nextFetchOffset: string }>;
    };
    return parsed.positions;
  }
}

export interface CachedRetrySchedule {
  groupId: string;
  partitionId: string;
  offset: string;
  retryCount: number;
  backoffMs: number;
  nextRetryAt: string;
}

export class RetryCacheRepository {
  constructor(private readonly redis: Redis) {}

  async setRetrySchedule(
    groupId: string,
    partitionId: string,
    offset: bigint,
    nextRetryAt: Date,
    retryCount: number,
    backoffMs: number,
    ttlSeconds = 86400,
  ): Promise<void> {
    const payload: CachedRetrySchedule = {
      groupId,
      partitionId,
      offset: offset.toString(),
      retryCount,
      backoffMs,
      nextRetryAt: nextRetryAt.toISOString(),
    };
    await this.redis.setex(
      REDIS_KEYS.retrySchedule(groupId, partitionId, offset.toString()),
      ttlSeconds,
      JSON.stringify(payload),
    );
  }

  async getRetrySchedule(
    groupId: string,
    partitionId: string,
    offset: bigint,
  ): Promise<CachedRetrySchedule | null> {
    const raw = await this.redis.get(
      REDIS_KEYS.retrySchedule(groupId, partitionId, offset.toString()),
    );
    if (!raw) return null;
    return JSON.parse(raw) as CachedRetrySchedule;
  }
}

export class DlqCacheRepository {
  constructor(private readonly redis: Redis) {}

  async invalidateCount(groupId: string): Promise<void> {
    await this.redis.del(REDIS_KEYS.dlqCount(groupId));
  }
}

export class MetricsPubSubRepository {
  constructor(private readonly redis: Redis) {}

  async publishMessagePublished(event: MessagePublishedEvent): Promise<void> {
    await this.redis.publish(REDIS_CHANNELS.MESSAGE_PUBLISHED, JSON.stringify(event));
  }

  async publishOffsetCommitted(event: OffsetCommittedEvent): Promise<void> {
    await this.redis.publish(REDIS_CHANNELS.OFFSET_COMMITTED, JSON.stringify(event));
  }
}

export type { Redis };
