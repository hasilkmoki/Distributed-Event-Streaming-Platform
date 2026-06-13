import express from 'express';
import type { Logger } from '@streamforge/logging';
import { errorHandlerMiddleware } from './middleware/error-handler.middleware.js';
import { requestContextMiddleware } from './middleware/request-context.middleware.js';
import { createRequestLoggingMiddleware } from './middleware/request-logging.middleware.js';
import type { Router } from 'express';

export function createApp(logger: Logger, routes: Router): express.Application {
  const app = express();

  app.disable('x-powered-by');
  app.use(express.json({ limit: '6mb' }));
  app.use(requestContextMiddleware);
  app.use(createRequestLoggingMiddleware(logger));

  app.get('/health', (_req, res) => {
    res.status(200).json({ status: 'ok' });
  });

  app.use('/api/v1', routes);

  app.use(errorHandlerMiddleware);

  return app;
}
