import { createServer } from 'node:http';
import { loadConfig } from '@streamforge/config';
import { createLogger } from '@streamforge/logging';
import { createApp } from './app.js';
import { createApiRoutes, createContainer, shutdownContainer } from './di/container.js';

async function bootstrap(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger({
    serviceName: config.SERVICE_NAME,
    level: config.LOG_LEVEL,
    nodeEnv: config.NODE_ENV,
  });

  const container = createContainer(logger);

  await container.database.connect();
  logger.info('Connected to PostgreSQL');

  await container.redis.connect();
  logger.info('Connected to Redis');

  const routes = createApiRoutes(container);
  const app = createApp(logger, routes, {
    corsOrigin: container.corsOrigin,
    monitoringController: container.monitoringController,
    metricsService: container.metricsService,
  });

  const server = createServer(app);
  container.websocketHub.attach(server);

  server.listen(config.PORT, config.HOST, () => {
    logger.info({ port: config.PORT, host: config.HOST }, 'StreamForge API started');
  });

  const shutdown = async (signal: string): Promise<void> => {
    logger.info({ signal }, 'Shutdown signal received');

    await new Promise<void>((resolve) => {
      server.close(() => {
        logger.info('HTTP server closed');
        resolve();
      });
    });

    try {
      await shutdownContainer(container);
      process.exit(0);
    } catch (error) {
      logger.error({ err: error }, 'Error during shutdown');
      process.exit(1);
    }
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
}

bootstrap().catch((error) => {
  console.error('Failed to start API:', error);
  process.exit(1);
});
