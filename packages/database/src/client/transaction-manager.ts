import type { Logger } from '@streamforge/logging';
import type pg from 'pg';
import { wrapPgError } from '../errors/database.errors.js';

export type TransactionIsolationLevel =
  | 'READ COMMITTED'
  | 'REPEATABLE READ'
  | 'SERIALIZABLE';

export interface TransactionOptions {
  isolationLevel?: TransactionIsolationLevel;
}

export class TransactionManager {
  constructor(
    private readonly pool: pg.Pool,
    private readonly logger: Logger,
  ) {}

  async runInTransaction<T>(
    fn: (client: pg.PoolClient) => Promise<T>,
    options: TransactionOptions = {},
  ): Promise<T> {
    const client = await this.pool.connect();

    try {
      await client.query('BEGIN');

      if (options.isolationLevel) {
        await client.query(`SET TRANSACTION ISOLATION LEVEL ${options.isolationLevel}`);
      }

      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      try {
        await client.query('ROLLBACK');
      } catch (rollbackError) {
        this.logger.error({ err: rollbackError }, 'Failed to rollback transaction');
      }

      this.logger.error({ err: error }, 'Transaction rolled back');
      throw wrapPgError(error, 'Transaction failed');
    } finally {
      client.release();
    }
  }

  /** Runs work inside an existing client transaction when provided; otherwise opens a new one. */
  async withClient<T>(
    client: pg.PoolClient | undefined,
    fn: (activeClient: pg.PoolClient) => Promise<T>,
  ): Promise<T> {
    if (client) {
      return fn(client);
    }
    return this.runInTransaction(fn);
  }
}
