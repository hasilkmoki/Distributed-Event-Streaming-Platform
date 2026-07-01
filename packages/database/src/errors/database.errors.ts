import { ErrorCode } from '@streamforge/core';

export class DatabaseError extends Error {
  constructor(
    message: string,
    public readonly code: string,
    public readonly cause?: unknown,
  ) {
    super(message);
    this.name = 'DatabaseError';
  }
}

export class DatabaseConnectionError extends DatabaseError {
  constructor(message: string, cause?: unknown) {
    super(message, ErrorCode.BROKER_UNAVAILABLE, cause);
    this.name = 'DatabaseConnectionError';
  }
}

export class DatabaseQueryError extends DatabaseError {
  constructor(
    message: string,
    public readonly pgCode?: string,
    cause?: unknown,
  ) {
    super(message, ErrorCode.INTERNAL_ERROR, cause);
    this.name = 'DatabaseQueryError';
  }
}

export class DatabaseUniqueViolationError extends DatabaseQueryError {
  constructor(message: string, pgCode?: string, cause?: unknown) {
    super(message, pgCode, cause);
    this.name = 'DatabaseUniqueViolationError';
  }
}

const PG_UNIQUE_VIOLATION = '23505';
const PG_FOREIGN_KEY_VIOLATION = '23503';

export function wrapPgError(error: unknown, context: string): DatabaseError {
  if (error instanceof DatabaseError) {
    return error;
  }

  const pgError = error as { code?: string; message?: string; detail?: string };
  const message = pgError.message ?? 'Unknown database error';
  const detail = pgError.detail ? ` (${pgError.detail})` : '';

  if (pgError.code === PG_UNIQUE_VIOLATION) {
    return new DatabaseUniqueViolationError(`${context}: ${message}${detail}`, pgError.code, error);
  }

  if (pgError.code === PG_FOREIGN_KEY_VIOLATION) {
    return new DatabaseQueryError(`${context}: ${message}${detail}`, pgError.code, error);
  }

  return new DatabaseQueryError(`${context}: ${message}${detail}`, pgError.code, error);
}
