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
import { validateRequest } from '../middleware/validate.middleware.js';

export function createRoutes(
  topicController: TopicController,
  producerController: ProducerController,
  consumerController: ConsumerController,
  consumerGroupController: ConsumerGroupController,
  offsetController: OffsetController,
  retryController: RetryController,
  dlqController: DlqController,
): Router {
  const router = Router();

  router.post('/topics', validateRequest(createTopicSchema, 'body'), topicController.createTopic);
  router.get('/topics', validateRequest(listTopicsQuerySchema, 'query'), topicController.listTopics);

  router.post('/publish', validateRequest(publishMessageSchema, 'body'), producerController.publishMessage);
  router.post(
    '/publish/batch',
    validateRequest(batchPublishMessageSchema, 'body'),
    producerController.batchPublishMessages,
  );

  router.post('/groups', validateRequest(createConsumerGroupSchema, 'body'), consumerGroupController.createGroup);
  router.post('/groups/join', validateRequest(joinGroupSchema, 'body'), consumerGroupController.joinGroup);
  router.post('/groups/leave', validateRequest(leaveGroupSchema, 'body'), consumerGroupController.leaveGroup);
  router.get('/groups/:id/status', consumerGroupController.getGroupStatus);

  router.post(
    '/consumers/register',
    validateRequest(registerConsumerSchema, 'body'),
    consumerController.registerConsumer,
  );
  router.post(
    '/consumers/subscribe',
    validateRequest(subscribeConsumerSchema, 'body'),
    consumerController.subscribeConsumer,
  );
  router.get(
    '/consume',
    validateRequest(consumeMessageQuerySchema, 'query'),
    consumerController.consumeMessages,
  );
  router.post('/ack', validateRequest(acknowledgeMessageSchema, 'body'), consumerController.acknowledgeMessages);

  router.post(
    '/offsets/commit',
    validateRequest(commitOffsetSchema, 'body'),
    offsetController.commitOffsets,
  );
  router.post(
    '/offsets/reset',
    validateRequest(resetOffsetSchema, 'body'),
    offsetController.resetOffsets,
  );
  router.get(
    '/offsets/:consumerId',
    validateRequest(consumerOffsetsQuerySchema, 'query'),
    offsetController.getConsumerOffsets,
  );
  router.get(
    '/offsets/:consumerId/recovery',
    validateRequest(consumerOffsetsQuerySchema, 'query'),
    offsetController.getRecoveryPositions,
  );

  router.post('/retry', validateRequest(retryMessageSchema, 'body'), retryController.scheduleRetry);
  router.get(
    '/retry/status',
    validateRequest(retryStatusQuerySchema, 'query'),
    retryController.getRetryStatus,
  );

  router.get('/dlq', validateRequest(listDlqQuerySchema, 'query'), dlqController.listDlqMessages);
  router.post(
    '/dlq/reprocess',
    validateRequest(reprocessDlqMessageSchema, 'body'),
    dlqController.reprocessMessage,
  );
  router.delete('/dlq/:id', dlqController.deleteMessage);

  return router;
}
