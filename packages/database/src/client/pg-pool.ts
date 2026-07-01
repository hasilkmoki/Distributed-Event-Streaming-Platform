import pg from 'pg';

export interface PgPoolOptions {
  connectionString: string;
  max: number;
  min?: number;
  idleTimeoutMillis?: number;
  connectionTimeoutMillis?: number;
  statementTimeoutMs?: number;
  applicationName?: string;
}

export function createPgPool(options: PgPoolOptions): pg.Pool {
  const pool = new pg.Pool({
    connectionString: options.connectionString,
    max: options.max,
    min: options.min ?? 2,
    idleTimeoutMillis: options.idleTimeoutMillis ?? 30_000,
    connectionTimeoutMillis: options.connectionTimeoutMillis ?? 5_000,
    allowExitOnIdle: false,
    application_name: options.applicationName ?? 'streamforge',
  });

  pool.on('error', (error) => {
    console.error('[pg-pool] Unexpected idle client error', error);
  });

  if (options.statementTimeoutMs !== undefined && options.statementTimeoutMs > 0) {
    pool.on('connect', (client) => {
      void client.query(`SET statement_timeout = ${options.statementTimeoutMs}`);
    });
  }

  return pool;
}

export type DbClient = pg.PoolClient;
export type Queryable = pg.Pool | pg.PoolClient;

export interface PoolStats {
  totalCount: number;
  idleCount: number;
  waitingCount: number;
}

export function getPoolStats(pool: pg.Pool): PoolStats {
  return {
    totalCount: pool.totalCount,
    idleCount: pool.idleCount,
    waitingCount: pool.waitingCount,
  };
}
