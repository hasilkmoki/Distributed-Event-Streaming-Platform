import type { ConsumerGroup, Partition, Topic } from '@streamforge/core';
import { REDIS_CACHE_TTL, REDIS_KEYS } from '@streamforge/core';
import type Redis from 'ioredis';
import { wrapRedisError } from '../errors/redis.errors.js';

export interface CacheStats {
  hits: number;
  misses: number;
  hitRate: number;
}

interface CachedEnvelope<T> {
  data: T;
  cachedAt: string;
}

function serialize(value: unknown): string {
  return JSON.stringify(value, (_key, entry) =>
    typeof entry === 'bigint' ? entry.toString() : entry,
  );
}

function deserialize<T>(raw: string): T {
  return JSON.parse(raw) as T;
}

export class CacheService {
  private localHits = 0;
  private localMisses = 0;

  constructor(private readonly redis: Redis) {}

  async getTopicByName(name: string): Promise<Topic | null> {
    return this.get<Topic>(REDIS_KEYS.topicMetadataByName(name));
  }

  async setTopicByName(topic: Topic, ttlSeconds = REDIS_CACHE_TTL.TOPIC_METADATA_SECONDS): Promise<void> {
    await Promise.all([
      this.set(REDIS_KEYS.topicMetadataByName(topic.name), topic, ttlSeconds),
      this.set(REDIS_KEYS.topicMetadata(topic.id), topic, ttlSeconds),
    ]);
  }

  async getTopicById(topicId: string): Promise<Topic | null> {
    return this.get<Topic>(REDIS_KEYS.topicMetadata(topicId));
  }

  async invalidateTopic(topic: Topic): Promise<void> {
    await Promise.all([
      this.redis.del(REDIS_KEYS.topicMetadata(topic.id)),
      this.redis.del(REDIS_KEYS.topicMetadataByName(topic.name)),
      this.redis.del(REDIS_KEYS.partitionsByTopic(topic.id)),
    ]);
  }

  async getConsumerGroup(groupId: string): Promise<ConsumerGroup | null> {
    return this.get<ConsumerGroup>(REDIS_KEYS.consumerGroupMetadata(groupId));
  }

  async setConsumerGroup(
    group: ConsumerGroup,
    ttlSeconds = REDIS_CACHE_TTL.CONSUMER_GROUP_METADATA_SECONDS,
  ): Promise<void> {
    await this.set(REDIS_KEYS.consumerGroupMetadata(group.groupId), group, ttlSeconds);
  }

  async invalidateConsumerGroup(groupId: string): Promise<void> {
    await this.redis.del(REDIS_KEYS.consumerGroupMetadata(groupId));
  }

  async getPartitionsByTopic(topicId: string): Promise<Partition[] | null> {
    return this.get<Partition[]>(REDIS_KEYS.partitionsByTopic(topicId));
  }

  async setPartitionsByTopic(
    topicId: string,
    partitions: Partition[],
    ttlSeconds = REDIS_CACHE_TTL.PARTITION_METADATA_SECONDS,
  ): Promise<void> {
    await this.set(REDIS_KEYS.partitionsByTopic(topicId), partitions, ttlSeconds);
    await Promise.all(
      partitions.map((partition) =>
        this.set(REDIS_KEYS.partitionMetadata(partition.id), partition, ttlSeconds),
      ),
    );
  }

  async getPartition(partitionId: string): Promise<Partition | null> {
    return this.get<Partition>(REDIS_KEYS.partitionMetadata(partitionId));
  }

  async invalidatePartitionsByTopic(topicId: string): Promise<void> {
    await this.redis.del(REDIS_KEYS.partitionsByTopic(topicId));
  }

  async getOrSetTopicByName(
    name: string,
    loader: () => Promise<Topic>,
    ttlSeconds = REDIS_CACHE_TTL.TOPIC_METADATA_SECONDS,
  ): Promise<Topic> {
    const cached = await this.getTopicByName(name);
    if (cached) {
      this.recordHit();
      return cached;
    }

    this.recordMiss();
    const topic = await loader();
    await this.setTopicByName(topic, ttlSeconds);
    return topic;
  }

  async getOrSetConsumerGroup(
    groupId: string,
    loader: () => Promise<ConsumerGroup>,
    ttlSeconds = REDIS_CACHE_TTL.CONSUMER_GROUP_METADATA_SECONDS,
  ): Promise<ConsumerGroup> {
    const cached = await this.getConsumerGroup(groupId);
    if (cached) {
      this.recordHit();
      return cached;
    }

    this.recordMiss();
    const group = await loader();
    await this.setConsumerGroup(group, ttlSeconds);
    return group;
  }

  async getOrSetPartitionsByTopic(
    topicId: string,
    loader: () => Promise<Partition[]>,
    ttlSeconds = REDIS_CACHE_TTL.PARTITION_METADATA_SECONDS,
  ): Promise<Partition[]> {
    const cached = await this.getPartitionsByTopic(topicId);
    if (cached) {
      this.recordHit();
      return cached;
    }

    this.recordMiss();
    const partitions = await loader();
    await this.setPartitionsByTopic(topicId, partitions, ttlSeconds);
    return partitions;
  }

  async getCacheStats(): Promise<CacheStats> {
    const raw = await this.redis.get(REDIS_KEYS.cacheStats());
    const persisted = raw ? (JSON.parse(raw) as CacheStats) : { hits: 0, misses: 0, hitRate: 0 };

    const hits = persisted.hits + this.localHits;
    const misses = persisted.misses + this.localMisses;
    const total = hits + misses;

    return {
      hits,
      misses,
      hitRate: total > 0 ? hits / total : 0,
    };
  }

  async persistCacheStats(): Promise<void> {
    const stats = await this.getCacheStats();
    await this.redis.setex(REDIS_KEYS.cacheStats(), REDIS_CACHE_TTL.SYSTEM_METRICS_SECONDS, serialize(stats));
    this.localHits = 0;
    this.localMisses = 0;
  }

  private async get<T>(key: string): Promise<T | null> {
    const raw = await this.redis.get(key);
    if (!raw) return null;
    const envelope = deserialize<CachedEnvelope<T>>(raw);
    return envelope.data;
  }

  private async set<T>(key: string, data: T, ttlSeconds: number): Promise<void> {
    try {
      const envelope: CachedEnvelope<T> = { data, cachedAt: new Date().toISOString() };
      await this.redis.setex(key, ttlSeconds, serialize(envelope));
    } catch (error) {
      throw wrapRedisError(error, `Failed to write cache key ${key}`);
    }
  }

  private recordHit(): void {
    this.localHits += 1;
  }

  private recordMiss(): void {
    this.localMisses += 1;
  }
}
