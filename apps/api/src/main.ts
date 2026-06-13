import { loadConfig } from '@streamforge/config';
import { createLogger } from '@streamforge/logging';
import { createRedisClient } from '@streamforge/redis';
import { createApp } from './app.js';
import { createApiRoutes, createContainer } from './di/container.js';

async function bootstrap(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger({
    serviceName: config.SERVICE_NAME,
    level: config.LOG_LEVEL,
    nodeEnv: config.NODE_ENV,
  });

  const redis = createRedisClient({
    url: config.REDIS_URL,
    keyPrefix: config.REDIS_KEY_PREFIX,
  });
  await redis.connect();
  logger.info('Connected to Redis');

  const container = createContainer(logger);
  const routes = createApiRoutes(container);
  const app = createApp(logger, routes);

  app.listen(config.PORT, config.HOST, () => {
    logger.info({ port: config.PORT, host: config.HOST }, 'StreamForge API started');
  });
}

bootstrap().catch((error) => {
  console.error('Failed to start API:', error);
  process.exit(1);
});
