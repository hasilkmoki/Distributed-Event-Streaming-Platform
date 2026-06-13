import { z } from 'zod';

const topicNameSchema = z
  .string()
  .min(3)
  .max(128)
  .regex(/^[a-zA-Z0-9._-]+$/, 'Invalid topic name format');

export const createTopicSchema = z.object({
  name: topicNameSchema,
  description: z.string().max(500).optional(),
  partition_count: z.number().int().min(1).max(256),
  replication_factor: z.number().int().min(1).max(3).optional(),
  retention_days: z.number().int().min(1).max(365).optional(),
  max_message_bytes: z.number().int().min(1024).max(10_485_760).optional(),
  retry_max_attempts: z.number().int().min(0).max(20).optional(),
  retry_base_backoff_ms: z.number().int().min(100).optional(),
  retry_max_backoff_ms: z.number().int().min(100).optional(),
  cleanup_policy: z.literal('delete').optional(),
});

export const listTopicsQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(200).optional().default(50),
  cursor: z.string().optional(),
  is_active: z
    .enum(['true', 'false'])
    .optional()
    .transform((v) => (v === undefined ? undefined : v === 'true')),
  name_prefix: z.string().max(64).optional(),
});

const messagePayloadSchema = z.record(z.unknown());

export const publishMessageSchema = z.object({
  topic: topicNameSchema,
  key: z.string().max(512).nullable().optional(),
  partition: z.number().int().min(0).nullable().optional(),
  payload: messagePayloadSchema,
  headers: z.record(z.unknown()).optional(),
  content_type: z.string().max(128).optional(),
  event_timestamp: z.string().datetime().optional(),
  producer_id: z.string().max(128).optional(),
  correlation_id: z.string().max(128).optional(),
  ack_mode: z.literal('leader_ack').optional(),
});

const batchMessageItemSchema = z.object({
  key: z.string().max(512).nullable().optional(),
  partition: z.number().int().min(0).nullable().optional(),
  payload: messagePayloadSchema,
  headers: z.record(z.unknown()).optional(),
  correlation_id: z.string().max(128).optional(),
});

export const batchPublishMessageSchema = z.object({
  topic: topicNameSchema,
  messages: z.array(batchMessageItemSchema).min(1).max(500),
  ack_mode: z.literal('leader_ack').optional(),
  atomic: z.boolean().optional().default(true),
});

export type CreateTopicInput = z.infer<typeof createTopicSchema>;
export type ListTopicsQueryInput = z.infer<typeof listTopicsQuerySchema>;
export type PublishMessageInput = z.infer<typeof publishMessageSchema>;
export type BatchPublishMessageInput = z.infer<typeof batchPublishMessageSchema>;

const groupIdSchema = z
  .string()
  .min(3)
  .max(128)
  .regex(/^[a-zA-Z0-9._-]+$/, 'Invalid group_id format');

const memberIdSchema = z.string().min(3).max(256);

export const registerConsumerSchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
  client_id: z.string().max(128).optional(),
  host: z.string().max(256).optional(),
  session_timeout_ms: z.number().int().min(6000).max(300_000).optional(),
  max_poll_interval_ms: z.number().int().min(10_000).max(3_600_000).optional(),
});

export const subscribeConsumerSchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
  topics: z.array(topicNameSchema).min(1).max(50),
});

export const consumeMessageQuerySchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
  max_records: z.coerce.number().int().min(1).max(1000).optional().default(100),
  max_bytes: z.coerce.number().int().min(1024).max(10_485_760).optional().default(1_048_576),
});

export const acknowledgeMessageSchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
  generation_id: z.string().optional(),
  offsets: z
    .array(
      z.object({
        topic: topicNameSchema,
        partition_index: z.number().int().min(0),
        offset: z.number().int().min(0),
      }),
    )
    .min(1),
  metadata: z.record(z.unknown()).optional(),
});

export const offsetReadQuerySchema = z.object({
  group_id: groupIdSchema,
  topic: topicNameSchema.optional(),
  include_lag: z
    .enum(['true', 'false'])
    .optional()
    .transform((v) => v !== 'false'),
});

export type RegisterConsumerInput = z.infer<typeof registerConsumerSchema>;
export type SubscribeConsumerInput = z.infer<typeof subscribeConsumerSchema>;
export type ConsumeMessageQueryInput = z.infer<typeof consumeMessageQuerySchema>;
export type AcknowledgeMessageInput = z.infer<typeof acknowledgeMessageSchema>;
export type OffsetReadQueryInput = z.infer<typeof offsetReadQuerySchema>;

export const createConsumerGroupSchema = z.object({
  group_id: groupIdSchema,
  description: z.string().max(500).optional(),
  session_timeout_ms: z.number().int().min(6000).max(300_000).optional(),
  max_poll_interval_ms: z.number().int().min(10_000).max(3_600_000).optional(),
  assignment_strategy: z.enum(['round_robin', 'range']).optional().default('round_robin'),
});

export const joinGroupSchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
  topics: z.array(topicNameSchema).min(1).max(50),
  client_id: z.string().max(128).optional(),
  host: z.string().max(256).optional(),
});

export const leaveGroupSchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
});

export type CreateConsumerGroupInput = z.infer<typeof createConsumerGroupSchema>;
export type JoinGroupInput = z.infer<typeof joinGroupSchema>;
export type LeaveGroupInput = z.infer<typeof leaveGroupSchema>;

const offsetEntrySchema = z.object({
  topic: topicNameSchema,
  partition_index: z.number().int().min(0),
  offset: z.number().int().min(0),
});

export const commitOffsetSchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
  offsets: z.array(offsetEntrySchema).min(1),
  metadata: z.record(z.unknown()).optional(),
});

const resetPartitionSchema = z.object({
  topic: topicNameSchema,
  partition_index: z.number().int().min(0),
  reset_to: z.enum(['earliest', 'latest', 'offset']),
  offset: z.number().int().min(0).optional(),
});

export const resetOffsetSchema = z.object({
  group_id: groupIdSchema,
  requested_by: z.string().min(3).max(128),
  reason: z.string().min(10).max(500),
  partitions: z.array(resetPartitionSchema).min(1),
});

export const consumerOffsetsQuerySchema = z.object({
  group_id: groupIdSchema,
});

export type CommitOffsetInput = z.infer<typeof commitOffsetSchema>;
export type ResetOffsetInput = z.infer<typeof resetOffsetSchema>;
export type ConsumerOffsetsQueryInput = z.infer<typeof consumerOffsetsQuerySchema>;

export const retryMessageSchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema,
  generation_id: z.string().optional(),
  topic: topicNameSchema,
  partition_index: z.number().int().min(0),
  offset: z.number().int().min(0),
  failure_reason: z.string().min(3).max(2000),
});

export const retryStatusQuerySchema = z.object({
  group_id: groupIdSchema,
  member_id: memberIdSchema.optional(),
  topic: topicNameSchema.optional(),
});

export const listDlqQuerySchema = z.object({
  group_id: groupIdSchema.optional(),
  topic: topicNameSchema.optional(),
  status: z.enum(['pending', 'reprocessed', 'deleted']).optional(),
  limit: z.coerce.number().int().min(1).max(200).optional().default(50),
  cursor: z.string().uuid().optional(),
});

export const reprocessDlqMessageSchema = z.object({
  dlq_id: z.string().uuid(),
  requested_by: z.string().min(3).max(128),
  target_topic: topicNameSchema.optional(),
  preserve_headers: z.boolean().optional().default(true),
});

export type RetryMessageInput = z.infer<typeof retryMessageSchema>;
export type RetryStatusQueryInput = z.infer<typeof retryStatusQuerySchema>;
export type ListDlqQueryInput = z.infer<typeof listDlqQuerySchema>;
export type ReprocessDlqMessageInput = z.infer<typeof reprocessDlqMessageSchema>;
