import type { NextFunction, Request, Response } from 'express';
import type { ZodSchema } from 'zod';

type RequestSource = 'body' | 'query' | 'params';

export function validateRequest(schema: ZodSchema, source: RequestSource = 'body') {
  return (req: Request, _res: Response, next: NextFunction): void => {
    const parsed = schema.parse(req[source]);
    (req as Request & { validated: unknown }).validated = parsed;
    next();
  };
}

declare global {
  namespace Express {
    interface Request {
      validated: unknown;
    }
  }
}

export function getValidated<T>(req: Request): T {
  return req.validated as T;
}
