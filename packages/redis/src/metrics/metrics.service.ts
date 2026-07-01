import type { SystemMetricsSnapshot } from '@streamforge/core';
import { REDIS_KEYS, REDIS_CACHE_TTL } from '@streamforge/core';
import type Redis from 'ioredis';

const LATENCY_SAMPLE_MAX = 1_000;
const THROUGHPUT_WINDOW_SECONDS = 60;

export class MetricsService {
  private publishSamples: number[] = [];
  private consumeSamples: number[] = [];
  private apiSamples: number[] = [];

  constructor(private readonly redis: Redis) {}

  recordPublishLatency(latencyMs: number): void {
    this.pushSample(this.publishSamples, latencyMs);
    void this.redis.lpush(REDIS_KEYS.publishLatency(), latencyMs.toString());
    void this.redis.ltrim(REDIS_KEYS.publishLatency(), 0, LATENCY_SAMPLE_MAX - 1);
    void this.incrementThroughput();
    void this.redis.incr(REDIS_KEYS.messagesPublishedTotal());
  }

  recordConsumeLatency(latencyMs: number, recordCount = 1): void {
    this.pushSample(this.consumeSamples, latencyMs);
    void this.redis.lpush(REDIS_KEYS.consumeLatency(), latencyMs.toString());
    void this.redis.ltrim(REDIS_KEYS.consumeLatency(), 0, LATENCY_SAMPLE_MAX - 1);
    if (recordCount > 0) {
      void this.redis.incrby(REDIS_KEYS.messagesConsumedTotal(), recordCount);
    }
  }

  recordApiResponseTime(latencyMs: number): void {
    this.pushSample(this.apiSamples, latencyMs);
    void this.redis.lpush(REDIS_KEYS.apiResponseTime(), latencyMs.toString());
    void this.redis.ltrim(REDIS_KEYS.apiResponseTime(), 0, LATENCY_SAMPLE_MAX - 1);
  }

  async incrementActiveConsumers(delta: number): Promise<void> {
    if (delta === 0) return;
    const key = REDIS_KEYS.activeConsumers();
    if (delta > 0) {
      await this.redis.incrby(key, delta);
    } else {
      await this.redis.decrby(key, Math.abs(delta));
    }
  }

  async getActiveConsumers(): Promise<number> {
    const value = await this.redis.get(REDIS_KEYS.activeConsumers());
    return Number(value ?? 0);
  }

  async getMessagesPerSecond(): Promise<number> {
    const value = await this.redis.get(REDIS_KEYS.messagesPerSecond());
    return Number(value ?? 0);
  }

  async getMessagesPublishedTotal(): Promise<number> {
    return Number((await this.redis.get(REDIS_KEYS.messagesPublishedTotal())) ?? 0);
  }

  async getMessagesConsumedTotal(): Promise<number> {
    return Number((await this.redis.get(REDIS_KEYS.messagesConsumedTotal())) ?? 0);
  }

  async getSnapshot(cacheHitRate: number, cacheHits: number, cacheMisses: number): Promise<SystemMetricsSnapshot> {
    const [
      publishLatencyMs,
      consumeLatencyMs,
      apiResponseTimeMs,
      messagesPerSecond,
      activeConsumers,
      messagesPublishedTotal,
      messagesConsumedTotal,
    ] = await Promise.all([
      this.readLatencyStats(REDIS_KEYS.publishLatency(), this.publishSamples),
      this.readLatencyStats(REDIS_KEYS.consumeLatency(), this.consumeSamples),
      this.readLatencyStats(REDIS_KEYS.apiResponseTime(), this.apiSamples),
      this.getMessagesPerSecond(),
      this.getActiveConsumers(),
      this.getMessagesPublishedTotal(),
      this.getMessagesConsumedTotal(),
    ]);

    const snapshot: SystemMetricsSnapshot = {
      publishLatencyMs,
      consumeLatencyMs,
      apiResponseTimeMs,
      cacheHitRate,
      cacheHits,
      cacheMisses,
      messagesPerSecond,
      messagesPublishedTotal,
      messagesConsumedTotal,
      activeConsumers,
      updatedAt: new Date().toISOString(),
    };

    await this.redis.setex(
      REDIS_KEYS.systemMetrics(),
      REDIS_CACHE_TTL.SYSTEM_METRICS_SECONDS,
      JSON.stringify(snapshot),
    );

    return snapshot;
  }

  async getPersistedSnapshot(): Promise<SystemMetricsSnapshot | null> {
    const raw = await this.redis.get(REDIS_KEYS.systemMetrics());
    if (!raw) return null;
    const parsed = JSON.parse(raw) as SystemMetricsSnapshot;
    return {
      ...parsed,
      apiResponseTimeMs: parsed.apiResponseTimeMs ?? { avg: 0, p99: 0, count: 0 },
      messagesPublishedTotal: parsed.messagesPublishedTotal ?? 0,
      messagesConsumedTotal: parsed.messagesConsumedTotal ?? 0,
    };
  }

  private async incrementThroughput(): Promise<void> {
    const key = REDIS_KEYS.messagesPerSecond();
    const count = await this.redis.incr(key);
    if (count === 1) {
      await this.redis.expire(key, THROUGHPUT_WINDOW_SECONDS);
    }
  }

  private async readLatencyStats(
    key: string,
    localSamples: number[],
  ): Promise<{ avg: number; p99: number; count: number }> {
    const remoteRaw = await this.redis.lrange(key, 0, LATENCY_SAMPLE_MAX - 1);
    const remoteSamples = remoteRaw.map((value) => Number(value)).filter((value) => !Number.isNaN(value));
    const samples = remoteSamples.length > 0 ? remoteSamples : localSamples;

    if (samples.length === 0) {
      return { avg: 0, p99: 0, count: 0 };
    }

    const sorted = [...samples].sort((a, b) => a - b);
    const sum = sorted.reduce((total, value) => total + value, 0);
    const p99Index = Math.min(sorted.length - 1, Math.floor(sorted.length * 0.99));

    return {
      avg: Math.round((sum / sorted.length) * 100) / 100,
      p99: sorted[p99Index] ?? 0,
      count: sorted.length,
    };
  }

  private pushSample(samples: number[], value: number): void {
    samples.push(value);
    if (samples.length > LATENCY_SAMPLE_MAX) {
      samples.shift();
    }
  }
}
