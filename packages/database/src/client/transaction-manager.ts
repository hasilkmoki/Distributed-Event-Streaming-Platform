import type { Logger } from '@streamforge/logging';
import type pg from 'pg';

export class TransactionManager {
  constructor(
    private readonly pool: pg.Pool,
    private readonly logger: Logger,
  ) {}

  async runInTransaction<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      await client.query('ROLLBACK');
      this.logger.error({ err: error }, 'Transaction rolled back');
      throw error;
    } finally {
      client.release();
    }
  }
}
