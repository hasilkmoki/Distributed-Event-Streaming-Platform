export class RedisError extends Error {
  constructor(
    message: string,
    public readonly code: string,
    public readonly cause?: unknown,
  ) {
    super(message);
    this.name = 'RedisError';
  }
}

export class RedisConnectionError extends RedisError {
  constructor(message: string, cause?: unknown) {
    super(message, 'REDIS_CONNECTION_ERROR', cause);
    this.name = 'RedisConnectionError';
  }
}

export class RedisOperationError extends RedisError {
  constructor(message: string, cause?: unknown) {
    super(message, 'REDIS_OPERATION_ERROR', cause);
    this.name = 'RedisOperationError';
  }
}

export function wrapRedisError(error: unknown, context: string): RedisError {
  if (error instanceof RedisError) {
    return error;
  }
  const message = error instanceof Error ? error.message : 'Unknown Redis error';
  return new RedisOperationError(`${context}: ${message}`, error);
}
