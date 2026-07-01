import type pg from 'pg';

/** Resolves a transaction client or falls back to the shared pool. */
export function getClient(pool: pg.Pool, client?: unknown): pg.Pool | pg.PoolClient {
  return (client as pg.PoolClient | undefined) ?? pool;
}

export function requireClient(client: unknown): pg.PoolClient {
  if (!client) {
    throw new Error('Database client is required for this operation');
  }
  return client as pg.PoolClient;
}

export function toBigInt(value: string | number | bigint | null | undefined): bigint {
  if (value === null || value === undefined) {
    return 0n;
  }
  return BigInt(value);
}

export function toOptionalBigInt(value: string | null | undefined): bigint | null {
  if (value === null || value === undefined) {
    return null;
  }
  return BigInt(value);
}
