import { loadConfig } from '@streamforge/config';
import {
  ConsumerGroupRepository,
  createPgPool,
  DlqRepository,
  MessageReadRepository,
  MessageRepository,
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
  OffsetService,
  PartitionAssignmentService,
  PartitionRouterService,
  ProducerService,
  RetryService,
  TopicService,
} from '@streamforge/modules';
import {
  AssignmentCacheRepository,
  createRedisClient,
  DlqCacheRepository,
  MetricsPubSubRepository,
  OffsetCacheRepository,
  RetryCacheRepository,
  SessionCacheRepository,
} from '@streamforge/redis';
import { ConsumerGroupController } from '../controllers/consumer-group.controller.js';
import { ConsumerController } from '../controllers/consumer.controller.js';
import { DlqController } from '../controllers/dlq.controller.js';
import { OffsetController } from '../controllers/offset.controller.js';
import { ProducerController } from '../controllers/producer.controller.js';
import { RetryController } from '../controllers/retry.controller.js';
import { TopicController } from '../controllers/topic.controller.js';
import { createRoutes } from '../routes/v1.routes.js';

export interface AppContainer {
  topicController: TopicController;
  producerController: ProducerController;
  consumerController: ConsumerController;
  consumerGroupController: ConsumerGroupController;
  offsetController: OffsetController;
  retryController: RetryController;
  dlqController: DlqController;
}

export function createContainer(logger: ReturnType<typeof createLogger>): AppContainer {
  const config = loadConfig();

  const pool = createPgPool({
    connectionString: config.DATABASE_URL,
    max: config.PG_POOL_MAX,
  });

  const redis = createRedisClient({
    url: config.REDIS_URL,
    keyPrefix: config.REDIS_KEY_PREFIX,
  });

  const topicRepository = new TopicRepository(pool);
  const partitionRepository = new PartitionRepository(pool);
  const messageRepository = new MessageRepository();
  const messageReadRepository = new MessageReadRepository(pool);
  const consumerGroupRepository = new ConsumerGroupRepository(pool);
  const offsetRepository = new OffsetRepository(pool);
  const transactionManager = new TransactionManager(pool, logger);
  const metricsPubSub = new MetricsPubSubRepository(redis);
  const sessionCache = new SessionCacheRepository(redis);
  const assignmentCache = new AssignmentCacheRepository(redis);
  const offsetCache = new OffsetCacheRepository(redis);
  const retryCache = new RetryCacheRepository(redis);
  const dlqCache = new DlqCacheRepository(redis);
  const retryRepository = new RetryRepository(pool);
  const dlqRepository = new DlqRepository(pool);

  const topicService = new TopicService(topicRepository, partitionRepository, logger);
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
    messageRepository,
    partitionRepository,
    transactionManager,
    partitionRouter,
    topicService,
    metricsPubSub,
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
    logger,
  );

  return {
    topicController: new TopicController(topicService),
    producerController: new ProducerController(producerService),
    consumerController: new ConsumerController(consumerService),
    consumerGroupController: new ConsumerGroupController(consumerGroupService),
    offsetController: new OffsetController(offsetService),
    retryController: new RetryController(retryService),
    dlqController: new DlqController(dlqService),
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
  );
}
