import type { Logger } from '@streamforge/logging';
import type Redis from 'ioredis';
import { RedisConnectionError, wrapRedisError } from '../errors/redis.errors.js';
import {
  createRedisClient,
  createRedisSubscriber,
  type RedisClientOptions,
} from './redis-client.js';

export interface RedisConnectionStats {
  commandStatus: string;
  subscriberStatus: string;
}

export class RedisConnectionManager {
  private readonly commandClient: Redis;
  private readonly subscriberClient: Redis;
  private connected = false;
  private shuttingDown = false;

  constructor(
    private readonly options: RedisClientOptions,
    private readonly logger: Logger,
  ) {
    this.commandClient = createRedisClient(options.url, options);
    this.subscriberClient = createRedisSubscriber(options.url, options);
    this.attachEventHandlers(this.commandClient, 'command');
    this.attachEventHandlers(this.subscriberClient, 'subscriber');
  }

  getCommandClient(): Redis {
    if (this.shuttingDown) {
      throw new RedisConnectionError('Redis connection manager is shutting down');
    }
    return this.commandClient;
  }

  getSubscriberClient(): Redis {
    if (this.shuttingDown) {
      throw new RedisConnectionError('Redis subscriber is shutting down');
    }
    return this.subscriberClient;
  }

  async connect(): Promise<void> {
    try {
      if (this.commandClient.status === 'wait') {
        await this.commandClient.connect();
      }
      if (this.subscriberClient.status === 'wait') {
        await this.subscriberClient.connect();
      }

      await this.commandClient.ping();
      this.connected = true;

      this.logger.info(
        {
          keyPrefix: this.options.keyPrefix,
          commandStatus: this.commandClient.status,
          subscriberStatus: this.subscriberClient.status,
        },
        'Redis connection pool ready',
      );
    } catch (error) {
      throw new RedisConnectionError('Failed to connect to Redis', error);
    }
  }

  async healthCheck(timeoutMs = 3_000): Promise<{
    healthy: boolean;
    latencyMs: number;
    stats: RedisConnectionStats;
  }> {
    const started = Date.now();

    try {
      await Promise.race([
        this.commandClient.ping(),
        new Promise<never>((_, reject) => {
          setTimeout(() => reject(new Error('Redis health check timed out')), timeoutMs);
        }),
      ]);

      return {
        healthy: true,
        latencyMs: Date.now() - started,
        stats: this.getStats(),
      };
    } catch (error) {
      this.logger.warn({ err: error }, 'Redis health check failed');
      return {
        healthy: false,
        latencyMs: Date.now() - started,
        stats: this.getStats(),
      };
    }
  }

  getStats(): RedisConnectionStats {
    return {
      commandStatus: this.commandClient.status,
      subscriberStatus: this.subscriberClient.status,
    };
  }

  isConnected(): boolean {
    return this.connected && this.commandClient.status === 'ready';
  }

  async shutdown(): Promise<void> {
    if (this.shuttingDown) {
      return;
    }

    this.shuttingDown = true;
    this.logger.info('Closing Redis connections');

    try {
      await Promise.allSettled([
        this.subscriberClient.quit(),
        this.commandClient.quit(),
      ]);
      this.connected = false;
      this.logger.info('Redis connections closed');
    } catch (error) {
      throw wrapRedisError(error, 'Failed to close Redis connections');
    }
  }

  private attachEventHandlers(client: Redis, role: string): void {
    client.on('connect', () => {
      this.logger.debug({ role }, 'Redis client connected');
    });
    client.on('ready', () => {
      this.logger.debug({ role }, 'Redis client ready');
    });
    client.on('reconnecting', (delayMs: number) => {
      this.logger.warn({ role, delayMs }, 'Redis client reconnecting');
    });
    client.on('error', (error: Error) => {
      this.logger.error({ err: error, role }, 'Redis client error');
    });
    client.on('close', () => {
      this.logger.warn({ role }, 'Redis client connection closed');
    });
  }
}
