import express from 'express';
import type { Logger } from '@streamforge/logging';
import type { MetricsService } from '@streamforge/redis';
import type { MonitoringController } from './controllers/monitoring.controller.js';
import { asyncHandler } from './middleware/async-handler.middleware.js';
import { errorHandlerMiddleware } from './middleware/error-handler.middleware.js';
import { requestContextMiddleware } from './middleware/request-context.middleware.js';
import { createRequestLoggingMiddleware } from './middleware/request-logging.middleware.js';
import type { Router } from 'express';

export interface AppOptions {
  corsOrigin: string;
  monitoringController: MonitoringController;
  metricsService: MetricsService;
}

export function createApp(logger: Logger, routes: Router, options: AppOptions): express.Application {
  const app = express();
  const { corsOrigin, monitoringController, metricsService } = options;

  app.disable('x-powered-by');
  app.use((req, res, next) => {
    res.header('Access-Control-Allow-Origin', corsOrigin);
    res.header('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
    res.header('Access-Control-Allow-Headers', 'Content-Type, X-Request-Id');
    if (req.method === 'OPTIONS') {
      res.sendStatus(204);
      return;
    }
    next();
  });
  app.use(express.json({ limit: '6mb' }));
  app.use(requestContextMiddleware);
  app.use(createRequestLoggingMiddleware(logger, metricsService));

  app.get('/metrics', asyncHandler(monitoringController.getMetrics));
  app.get('/health', asyncHandler(monitoringController.getHealth));
  app.get('/system/status', asyncHandler(monitoringController.getSystemStatus));
  app.get('/topics/metrics', asyncHandler(monitoringController.getTopicMetrics));
  app.get('/consumers/metrics', asyncHandler(monitoringController.getConsumerMetrics));

  app.use('/api/v1', routes);

  app.use(errorHandlerMiddleware);

  return app;
}
