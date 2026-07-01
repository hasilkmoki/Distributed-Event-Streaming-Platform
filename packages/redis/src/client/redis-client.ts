import Redis, { type RedisOptions } from 'ioredis';

export interface RedisClientOptions {
  url: string;
  keyPrefix: string;
  maxRetriesPerRequest?: number | null;
  connectTimeoutMs?: number;
  commandTimeoutMs?: number;
  enableReadyCheck?: boolean;
  lazyConnect?: boolean;
}

function buildRedisOptions(options: RedisClientOptions): RedisOptions {
  return {
    keyPrefix: options.keyPrefix,
    maxRetriesPerRequest: options.maxRetriesPerRequest ?? 3,
    connectTimeout: options.connectTimeoutMs ?? 5_000,
    enableReadyCheck: options.enableReadyCheck ?? true,
    lazyConnect: options.lazyConnect ?? true,
    retryStrategy: (times: number) => {
      if (times > 10) return null;
      return Math.min(times * 200, 3_000);
    },
    reconnectOnError: (error: Error) => {
      const targetErrors = ['READONLY', 'ECONNRESET', 'ETIMEDOUT'];
      return targetErrors.some((code) => error.message.includes(code));
    },
  };
}

export function createRedisClient(url: string, options: RedisClientOptions): Redis {
  return new Redis(url, buildRedisOptions(options));
}

export function createRedisSubscriber(url: string, options: RedisClientOptions): Redis {
  return new Redis(url, {
    ...buildRedisOptions(options),
    maxRetriesPerRequest: null,
  });
}

export type { Redis };
