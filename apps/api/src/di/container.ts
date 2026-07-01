import { loadConfig } from '@streamforge/config';
import {
  ConsumerGroupRepository,
  DatabaseConnectionManager,
  DlqRepository,
  MessageReadRepository,
  MessageRepository,
  MessagePersistenceRepository,
  MonitoringRepository,
  OffsetRepository,
  PartitionRepository,
  RetryRepository,
  TopicRepository,
  TransactionManager,
} from '@streamforge/database';
import { createLogger } from '@streamforge/logging';
import {
  AcknowledgementService,
  ConsumerGroupService,
  ConsumerService,
  DlqService,
  MonitoringService,
  OffsetService,
  PartitionAssignmentService,
  PartitionRouterService,
  ProducerService,
  RetryService,
  TopicService,
} from '@streamforge/modules';
import {
  AssignmentCacheRepository,
  CacheService,
  DlqCacheRepository,
  HealthCheckService,
  MetricsPubSubRepository,
  MetricsService,
  OffsetCacheRepository,
  PubSubService,
  RedisConnectionManager,
  RetryCacheRepository,
  SessionCacheRepository,
} from '@streamforge/redis';
import { ConsumerGroupController } from '../controllers/consumer-group.controller.js';
import { ConsumerController } from '../controllers/consumer.controller.js';
import { DlqController } from '../controllers/dlq.controller.js';
import { MonitoringController } from '../controllers/monitoring.controller.js';
import { OffsetController } from '../controllers/offset.controller.js';
import { ProducerController } from '../controllers/producer.controller.js';
import { RetryController } from '../controllers/retry.controller.js';
import { TopicController } from '../controllers/topic.controller.js';
import { createRoutes } from '../routes/v1.routes.js';
import { WebSocketHub } from '../websocket/websocket-hub.js';

export interface AppContainer {
  topicController: TopicController;
  producerController: ProducerController;
  consumerController: ConsumerController;
  consumerGroupController: ConsumerGroupController;
  offsetController: OffsetController;
  retryController: RetryController;
  dlqController: DlqController;
  monitoringController: MonitoringController;
  websocketHub: WebSocketHub;
  database: DatabaseConnectionManager;
  redis: RedisConnectionManager;
  healthCheckService: HealthCheckService;
  metricsService: MetricsService;
  logger: ReturnType<typeof createLogger>;
  corsOrigin: string;
}

export function createContainer(logger: ReturnType<typeof createLogger>): AppContainer {
  const config = loadConfig();

  const database = new DatabaseConnectionManager(
    {
      connectionString: config.DATABASE_URL,
      max: config.PG_POOL_MAX,
      min: config.PG_POOL_MIN,
      statementTimeoutMs: config.PG_STATEMENT_TIMEOUT_MS,
      applicationName: config.SERVICE_NAME,
    },
    logger,
  );

  const pool = database.getPool();

  const redis = new RedisConnectionManager(
    {
      url: config.REDIS_URL,
      keyPrefix: config.REDIS_KEY_PREFIX,
      maxRetriesPerRequest: config.REDIS_MAX_RETRIES,
      connectTimeoutMs: config.REDIS_CONNECT_TIMEOUT_MS,
      commandTimeoutMs: config.REDIS_COMMAND_TIMEOUT_MS,
    },
    logger,
  );

  const commandClient = redis.getCommandClient();
  const subscriberClient = redis.getSubscriberClient();

  const topicRepository = new TopicRepository(pool);
  const partitionRepository = new PartitionRepository(pool);
  const messageRepository = new MessageRepository();
  const messagePersistenceRepository = new MessagePersistenceRepository(
    partitionRepository,
    messageRepository,
  );
  const messageReadRepository = new MessageReadRepository(pool);
  const consumerGroupRepository = new ConsumerGroupRepository(pool);
  const offsetRepository = new OffsetRepository(pool);
  const monitoringRepository = new MonitoringRepository(pool);
  const transactionManager = new TransactionManager(pool, logger);
  const pubSubService = new PubSubService(commandClient, subscriberClient, logger);
  const metricsPubSub = new MetricsPubSubRepository(pubSubService);
  const cacheService = new CacheService(commandClient);
  const metricsService = new MetricsService(commandClient);
  const healthCheckService = new HealthCheckService(redis, cacheService, metricsService, logger);
  const sessionCache = new SessionCacheRepository(commandClient);
  const assignmentCache = new AssignmentCacheRepository(commandClient);
  const offsetCache = new OffsetCacheRepository(commandClient);
  const retryCache = new RetryCacheRepository(commandClient);
  const dlqCache = new DlqCacheRepository(commandClient);
  const retryRepository = new RetryRepository(pool);
  const dlqRepository = new DlqRepository(pool);

  const topicService = new TopicService(topicRepository, partitionRepository, cacheService, logger);
  const partitionRouter = new PartitionRouterService(partitionRepository);
  const partitionAssignmentService = new PartitionAssignmentService(
    consumerGroupRepository,
    partitionRepository,
    transactionManager,
    logger,
  );
  const offsetService = new OffsetService(
    consumerGroupRepository,
    offsetRepository,
    topicRepository,
    partitionRepository,
    transactionManager,
    offsetCache,
    metricsPubSub,
    logger,
  );
  const acknowledgementService = new AcknowledgementService(
    consumerGroupRepository,
    offsetService,
    assignmentCache,
    logger,
  );
  const producerService = new ProducerService(
    messagePersistenceRepository,
    partitionRepository,
    transactionManager,
    partitionRouter,
    topicService,
    pubSubService,
    metricsPubSub,
    metricsService,
    logger,
  );
  const retryService = new RetryService(
    consumerGroupRepository,
    topicRepository,
    partitionRepository,
    messageReadRepository,
    retryRepository,
    dlqRepository,
    offsetRepository,
    transactionManager,
    assignmentCache,
    retryCache,
    logger,
  );
  const dlqService = new DlqService(
    consumerGroupRepository,
    topicRepository,
    dlqRepository,
    producerService,
    transactionManager,
    dlqCache,
    logger,
  );
  const consumerGroupService = new ConsumerGroupService(
    consumerGroupRepository,
    topicRepository,
    offsetRepository,
    partitionRepository,
    partitionAssignmentService,
    sessionCache,
    assignmentCache,
    cacheService,
    logger,
  );
  const consumerService = new ConsumerService(
    consumerGroupRepository,
    messageReadRepository,
    topicRepository,
    partitionRepository,
    partitionAssignmentService,
    acknowledgementService,
    offsetService,
    sessionCache,
    assignmentCache,
    pubSubService,
    metricsService,
    logger,
  );
  const monitoringService = new MonitoringService(
    monitoringRepository,
    metricsService,
    cacheService,
    healthCheckService,
    database,
    redis,
    logger,
  );
  const websocketHub = new WebSocketHub(
    redis,
    monitoringService,
    logger,
    config.METRICS_BROADCAST_INTERVAL_MS,
    config.CORS_ORIGIN,
  );
  const monitoringController = new MonitoringController(
    monitoringService,
    () => websocketHub.isRunning(),
  );

  return {
    topicController: new TopicController(topicService),
    producerController: new ProducerController(producerService),
    consumerController: new ConsumerController(consumerService),
    consumerGroupController: new ConsumerGroupController(consumerGroupService),
    offsetController: new OffsetController(offsetService),
    retryController: new RetryController(retryService),
    dlqController: new DlqController(dlqService),
    monitoringController,
    websocketHub,
    database,
    redis,
    healthCheckService,
    metricsService,
    logger,
    corsOrigin: config.CORS_ORIGIN,
  };
}

export function createApiRoutes(container: AppContainer) {
  return createRoutes(
    container.topicController,
    container.producerController,
    container.consumerController,
    container.consumerGroupController,
    container.offsetController,
    container.retryController,
    container.dlqController,
    container.monitoringController,
  );
}

export async function shutdownContainer(container: AppContainer): Promise<void> {
  container.logger.info('Shutting down application resources');
  await container.websocketHub.shutdown();
  await container.redis.shutdown();
  await container.database.shutdown();
}
