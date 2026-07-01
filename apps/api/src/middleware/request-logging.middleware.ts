import type { NextFunction, Request, Response } from 'express';
import type { Logger } from '@streamforge/logging';
import type { MetricsService } from '@streamforge/redis';

declare global {
  namespace Express {
    interface Request {
      log: Logger;
    }
  }
}

export function createRequestLoggingMiddleware(
  rootLogger: Logger,
  metricsService?: MetricsService,
) {
  return (req: Request, res: Response, next: NextFunction): void => {
    const start = Date.now();
    req.log = rootLogger.child({ request_id: req.requestId });

    res.on('finish', () => {
      const durationMs = Date.now() - start;
      if (metricsService && !req.path.startsWith('/socket.io')) {
        metricsService.recordApiResponseTime(durationMs);
      }

      req.log.info(
        {
          method: req.method,
          path: req.path,
          status_code: res.statusCode,
          duration_ms: durationMs,
        },
        'Request completed',
      );
    });

    next();
  };
}
