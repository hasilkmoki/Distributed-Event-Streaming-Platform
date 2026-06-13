import type { NextFunction, Request, Response } from 'express';
import type { Logger } from '@streamforge/logging';

declare global {
  namespace Express {
    interface Request {
      log: Logger;
    }
  }
}

export function createRequestLoggingMiddleware(rootLogger: Logger) {
  return (req: Request, res: Response, next: NextFunction): void => {
    const start = Date.now();
    req.log = rootLogger.child({ request_id: req.requestId });

    res.on('finish', () => {
      req.log.info(
        {
          method: req.method,
          path: req.path,
          status_code: res.statusCode,
          duration_ms: Date.now() - start,
        },
        'Request completed',
      );
    });

    next();
  };
}
