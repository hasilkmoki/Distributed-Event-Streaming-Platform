import { Router } from 'express';
import {
  acknowledgeMessageSchema,
  batchPublishMessageSchema,
  commitOffsetSchema,
  consumeMessageQuerySchema,
  consumerOffsetsQuerySchema,
  createConsumerGroupSchema,
  createTopicSchema,
  joinGroupSchema,
  leaveGroupSchema,
  listTopicsQuerySchema,
  listDlqQuerySchema,
  publishMessageSchema,
  registerConsumerSchema,
  reprocessDlqMessageSchema,
  resetOffsetSchema,
  retryMessageSchema,
  retryStatusQuerySchema,
  subscribeConsumerSchema,
} from '@streamforge/validation';
import type { TopicController } from '../controllers/topic.controller.js';
import type { ProducerController } from '../controllers/producer.controller.js';
import type { ConsumerController } from '../controllers/consumer.controller.js';
import type { ConsumerGroupController } from '../controllers/consumer-group.controller.js';
import type { DlqController } from '../controllers/dlq.controller.js';
import type { OffsetController } from '../controllers/offset.controller.js';
import type { RetryController } from '../controllers/retry.controller.js';
import type { MonitoringController } from '../controllers/monitoring.controller.js';
import { asyncHandler } from '../middleware/async-handler.middleware.js';
import { validateRequest } from '../middleware/validate.middleware.js';

export function createRoutes(
  topicController: TopicController,
  producerController: ProducerController,
  consumerController: ConsumerController,
  consumerGroupController: ConsumerGroupController,
  offsetController: OffsetController,
  retryController: RetryController,
  dlqController: DlqController,
  monitoringController: MonitoringController,
): Router {
  const router = Router();

  router.post('/topics', validateRequest(createTopicSchema, 'body'), asyncHandler(topicController.createTopic));
  router.get('/topics', validateRequest(listTopicsQuerySchema, 'query'), asyncHandler(topicController.listTopics));
  router.get('/topics/metrics', asyncHandler(monitoringController.getTopicMetrics));

  router.post('/publish', validateRequest(publishMessageSchema, 'body'), asyncHandler(producerController.publishMessage));
  router.post(
    '/publish/batch',
    validateRequest(batchPublishMessageSchema, 'body'),
    asyncHandler(producerController.batchPublishMessages),
  );

  router.post('/groups', validateRequest(createConsumerGroupSchema, 'body'), asyncHandler(consumerGroupController.createGroup));
  router.post('/groups/join', validateRequest(joinGroupSchema, 'body'), asyncHandler(consumerGroupController.joinGroup));
  router.post('/groups/leave', validateRequest(leaveGroupSchema, 'body'), asyncHandler(consumerGroupController.leaveGroup));
  router.get('/groups/:id/status', asyncHandler(consumerGroupController.getGroupStatus));

  router.post(
    '/consumers/register',
    validateRequest(registerConsumerSchema, 'body'),
    asyncHandler(consumerController.registerConsumer),
  );
  router.get('/consumers/metrics', asyncHandler(monitoringController.getConsumerMetrics));
  router.post(
    '/consumers/subscribe',
    validateRequest(subscribeConsumerSchema, 'body'),
    asyncHandler(consumerController.subscribeConsumer),
  );
  router.get(
    '/consume',
    validateRequest(consumeMessageQuerySchema, 'query'),
    asyncHandler(consumerController.consumeMessages),
  );
  router.post('/ack', validateRequest(acknowledgeMessageSchema, 'body'), asyncHandler(consumerController.acknowledgeMessages));

  router.post(
    '/offsets/commit',
    validateRequest(commitOffsetSchema, 'body'),
    asyncHandler(offsetController.commitOffsets),
  );
  router.post(
    '/offsets/reset',
    validateRequest(resetOffsetSchema, 'body'),
    asyncHandler(offsetController.resetOffsets),
  );
  router.get(
    '/offsets/:consumerId',
    validateRequest(consumerOffsetsQuerySchema, 'query'),
    asyncHandler(offsetController.getConsumerOffsets),
  );
  router.get(
    '/offsets/:consumerId/recovery',
    validateRequest(consumerOffsetsQuerySchema, 'query'),
    asyncHandler(offsetController.getRecoveryPositions),
  );

  router.post('/retry', validateRequest(retryMessageSchema, 'body'), asyncHandler(retryController.scheduleRetry));
  router.get(
    '/retry/status',
    validateRequest(retryStatusQuerySchema, 'query'),
    asyncHandler(retryController.getRetryStatus),
  );

  router.get('/dlq', validateRequest(listDlqQuerySchema, 'query'), asyncHandler(dlqController.listDlqMessages));
  router.post(
    '/dlq/reprocess',
    validateRequest(reprocessDlqMessageSchema, 'body'),
    asyncHandler(dlqController.reprocessMessage),
  );
  router.delete('/dlq/:id', asyncHandler(dlqController.deleteMessage));

  return router;
}
