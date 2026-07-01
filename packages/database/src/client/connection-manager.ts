import type { Logger } from '@streamforge/logging';
import type pg from 'pg';
import { DatabaseConnectionError, wrapPgError } from '../errors/database.errors.js';
import {
  createPgPool,
  getPoolStats,
  type PgPoolOptions,
  type PoolStats,
} from './pg-pool.js';

export interface DatabaseConnectionOptions extends PgPoolOptions {
  healthCheckTimeoutMs?: number;
}

export interface DatabaseHealthCheck {
  healthy: boolean;
  latencyMs: number;
  pool: PoolStats;
}

export class DatabaseConnectionManager {
  private readonly pool: pg.Pool;
  private shuttingDown = false;

  constructor(
    private readonly options: DatabaseConnectionOptions,
    private readonly logger: Logger,
  ) {
    this.pool = createPgPool(options);
  }

  getPool(): pg.Pool {
    if (this.shuttingDown) {
      throw new DatabaseConnectionError('Database connection manager is shutting down');
    }
    return this.pool;
  }

  async connect(): Promise<void> {
    const client = await this.pool.connect();
    try {
      await client.query('SELECT 1');
      this.logger.info(
        {
          max: this.options.max,
          min: this.options.min ?? 2,
          applicationName: this.options.applicationName ?? 'streamforge',
        },
        'PostgreSQL connection pool ready',
      );
    } catch (error) {
      throw new DatabaseConnectionError('Failed to connect to PostgreSQL', error);
    } finally {
      client.release();
    }
  }

  async healthCheck(): Promise<DatabaseHealthCheck> {
    const started = Date.now();
    const timeoutMs = this.options.healthCheckTimeoutMs ?? 3_000;

    try {
      const client = await this.pool.connect();
      try {
        await Promise.race([
          client.query('SELECT 1 AS ok'),
          new Promise<never>((_, reject) => {
            setTimeout(() => reject(new Error('Health check timed out')), timeoutMs);
          }),
        ]);
      } finally {
        client.release();
      }

      return {
        healthy: true,
        latencyMs: Date.now() - started,
        pool: getPoolStats(this.pool),
      };
    } catch (error) {
      this.logger.warn({ err: error }, 'PostgreSQL health check failed');
      return {
        healthy: false,
        latencyMs: Date.now() - started,
        pool: getPoolStats(this.pool),
      };
    }
  }

  async shutdown(): Promise<void> {
    if (this.shuttingDown) {
      return;
    }

    this.shuttingDown = true;
    this.logger.info('Closing PostgreSQL connection pool');

    try {
      await this.pool.end();
      this.logger.info('PostgreSQL connection pool closed');
    } catch (error) {
      throw wrapPgError(error, 'Failed to close PostgreSQL pool');
    }
  }
}
