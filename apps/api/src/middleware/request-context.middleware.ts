import type { NextFunction, Request, Response } from 'express';
import { generateRequestId } from '@streamforge/logging';

declare global {
  namespace Express {
    interface Request {
      requestId: string;
    }
  }
}

export function requestContextMiddleware(req: Request, _res: Response, next: NextFunction): void {
  req.requestId = (req.headers['x-request-id'] as string | undefined) ?? generateRequestId();
  next();
}
