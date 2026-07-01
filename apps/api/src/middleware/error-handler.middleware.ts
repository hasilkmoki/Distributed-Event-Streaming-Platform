import type { NextFunction, Request, Response } from 'express';
import { AppError, ErrorCode } from '@streamforge/core';
import { DatabaseError } from '@streamforge/database';
import type { ErrorEnvelope } from '@streamforge/dto';
import { ZodError } from 'zod';

export function errorHandlerMiddleware(
  error: unknown,
  req: Request,
  res: Response,
  _next: NextFunction,
): void {
  const requestId = req.requestId ?? 'unknown';
  const timestamp = new Date().toISOString();

  if (error instanceof AppError) {
    const body: ErrorEnvelope = {
      error: {
        code: error.code,
        message: error.message,
        details: error.details,
        request_id: requestId,
        timestamp,
      },
    };
    res.status(error.httpStatus).json(body);
    return;
  }

  if (error instanceof DatabaseError) {
    const body: ErrorEnvelope = {
      error: {
        code: error.code,
        message: error.message,
        details: [],
        request_id: requestId,
        timestamp,
      },
    };
    res.status(error.code === ErrorCode.BROKER_UNAVAILABLE ? 503 : 500).json(body);
    return;
  }

  if (error instanceof ZodError) {
    const body: ErrorEnvelope = {
      error: {
        code: ErrorCode.VALIDATION_ERROR,
        message: 'Request validation failed',
        details: error.issues.map((issue) => ({
          field: issue.path.join('.'),
          message: issue.message,
        })),
        request_id: requestId,
        timestamp,
      },
    };
    res.status(400).json(body);
    return;
  }

  req.log?.error({ err: error }, 'Unhandled error');

  const body: ErrorEnvelope = {
    error: {
      code: ErrorCode.INTERNAL_ERROR,
      message: 'An unexpected error occurred',
      details: [],
      request_id: requestId,
      timestamp,
    },
  };
  res.status(500).json(body);
}
