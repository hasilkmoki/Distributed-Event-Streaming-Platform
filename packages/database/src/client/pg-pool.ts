import pg from 'pg';

export interface PgPoolOptions {
  connectionString: string;
  max: number;
}

export function createPgPool(options: PgPoolOptions): pg.Pool {
  return new pg.Pool({
    connectionString: options.connectionString,
    max: options.max,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });
}

export type DbClient = pg.PoolClient;
export type Queryable = pg.Pool | pg.PoolClient;
