export enum ErrorCode {
  VALIDATION_ERROR = 'VALIDATION_ERROR',
  TOPIC_NOT_FOUND = 'TOPIC_NOT_FOUND',
  TOPIC_ALREADY_EXISTS = 'TOPIC_ALREADY_EXISTS',
  INVALID_PARTITION = 'INVALID_PARTITION',
  MESSAGE_TOO_LARGE = 'MESSAGE_TOO_LARGE',
  BATCH_TOO_LARGE = 'BATCH_TOO_LARGE',
  INTERNAL_ERROR = 'INTERNAL_ERROR',
  BROKER_UNAVAILABLE = 'BROKER_UNAVAILABLE',
  GROUP_NOT_FOUND = 'GROUP_NOT_FOUND',
  GROUP_ALREADY_EXISTS = 'GROUP_ALREADY_EXISTS',
  MEMBER_NOT_FOUND = 'MEMBER_NOT_FOUND',
  MEMBER_ALREADY_EXISTS = 'MEMBER_ALREADY_EXISTS',
  PARTITION_NOT_ASSIGNED = 'PARTITION_NOT_ASSIGNED',
  REBALANCE_IN_PROGRESS = 'REBALANCE_IN_PROGRESS',
  INVALID_COMMIT_OFFSET = 'INVALID_COMMIT_OFFSET',
  OFFSET_OUT_OF_RANGE = 'OFFSET_OUT_OF_RANGE',
  GENERATION_STALE = 'GENERATION_STALE',
  RETRY_NOT_FOUND = 'RETRY_NOT_FOUND',
  DLQ_NOT_FOUND = 'DLQ_NOT_FOUND',
  DLQ_ALREADY_REPROCESSED = 'DLQ_ALREADY_REPROCESSED',
  MESSAGE_NOT_FOUND = 'MESSAGE_NOT_FOUND',
  RETRY_NOT_READY = 'RETRY_NOT_READY',
}

export interface ErrorDetail {
  field?: string;
  message: string;
}

export class AppError extends Error {
  constructor(
    public readonly code: ErrorCode,
    message: string,
    public readonly httpStatus: number,
    public readonly details: ErrorDetail[] = [],
  ) {
    super(message);
    this.name = 'AppError';
  }
}

export class ValidationError extends AppError {
  constructor(message: string, details: ErrorDetail[] = []) {
    super(ErrorCode.VALIDATION_ERROR, message, 400, details);
    this.name = 'ValidationError';
  }
}

export class NotFoundError extends AppError {
  constructor(code: ErrorCode, message: string) {
    super(code, message, 404);
    this.name = 'NotFoundError';
  }
}

export class ConflictError extends AppError {
  constructor(code: ErrorCode, message: string) {
    super(code, message, 409);
    this.name = 'ConflictError';
  }
}

export class UnprocessableError extends AppError {
  constructor(code: ErrorCode, message: string, details: ErrorDetail[] = []) {
    super(code, message, 422, details);
    this.name = 'UnprocessableError';
  }
}

export class ServiceUnavailableError extends AppError {
  constructor(message: string) {
    super(ErrorCode.BROKER_UNAVAILABLE, message, 503);
    this.name = 'ServiceUnavailableError';
  }
}

export class ForbiddenError extends AppError {
  constructor(code: ErrorCode, message: string) {
    super(code, message, 403);
    this.name = 'ForbiddenError';
  }
}

export interface Topic {
  id: string;
  name: string;
  description: string | null;
  partitionCount: number;
  replicationFactor: number;
  retentionDays: number;
  maxMessageBytes: number;
  retryMaxAttempts: number;
  retryBaseBackoffMs: number;
  retryMaxBackoffMs: number;
  cleanupPolicy: string;
  isActive: boolean;
  createdAt: Date;
  updatedAt: Date;
}

export interface Partition {
  id: string;
  topicId: string;
  partitionIndex: number;
  leaderBrokerId: string | null;
  logEndOffset: bigint;
  messageCount: bigint;
  oldestOffset: bigint;
  createdAt: Date;
  updatedAt: Date;
}

export interface Message {
  id: bigint;
  topicId: string;
  partitionId: string;
  offset: bigint;
  messageKey: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  contentType: string;
  producerId: string | null;
  correlationId: string | null;
  eventTimestamp: Date | null;
  ingestedAt: Date;
  sizeBytes: number;
  checksum: string | null;
}

export interface PublishedMessageResult {
  topic: string;
  partitionId: string;
  partitionIndex: number;
  offset: bigint;
  messageId: bigint;
  ingestedAt: Date;
  sizeBytes: number;
  checksum: string | null;
}

export const LIMITS = {
  MAX_BATCH_SIZE: 500,
  MAX_BATCH_BYTES: 5 * 1024 * 1024,
  MAX_PARTITION_COUNT: 256,
  MIN_PARTITION_COUNT: 1,
  DEFAULT_RETENTION_DAYS: 7,
  DEFAULT_MAX_MESSAGE_BYTES: 1024 * 1024,
  DEFAULT_RETRY_MAX_ATTEMPTS: 5,
  DEFAULT_RETRY_BASE_BACKOFF_MS: 1000,
  DEFAULT_RETRY_MAX_BACKOFF_MS: 300_000,
  DEFAULT_DLQ_MAX_RETRIES: 3,
} as const;

export interface ConsumerGroup {
  id: string;
  groupId: string;
  description: string | null;
  offsetCommitMode: string;
  autoCommitIntervalMs: number | null;
  sessionTimeoutMs: number;
  maxPollIntervalMs: number;
  assignmentStrategy: string;
  isActive: boolean;
  createdAt: Date;
  updatedAt: Date;
}

export interface ConsumerMember {
  id: string;
  consumerGroupId: string;
  memberId: string;
  clientId: string | null;
  host: string | null;
  subscribedTopicIds: string[];
  generationId: bigint;
  status: string;
  lastHeartbeatAt: Date;
  joinedAt: Date;
  leftAt: Date | null;
}

export interface PartitionAssignment {
  generationId: bigint;
  consumerGroupId: string;
  memberUuid: string;
  partitionId: string;
  topicId: string;
  topicName: string;
  partitionIndex: number;
  assignedAt: Date;
}

export interface CommittedOffset {
  id: string;
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  committedOffset: bigint;
  committedMetadata: Record<string, unknown>;
  committedByMemberId: string | null;
  committedAt: Date;
  updatedAt: Date;
}

export interface ConsumedMessage {
  topic: string;
  partitionId: string;
  partitionIndex: number;
  offset: bigint;
  messageId: bigint;
  key: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  ingestedAt: Date;
  eventTimestamp: Date | null;
}

export const REDIS_KEYS = {
  memberSession: (memberUuid: string) => `session:member:${memberUuid}`,
  assignment: (groupId: string, memberId: string) => `assignment:${groupId}:${memberId}`,
  committedOffset: (groupId: string, partitionId: string) => `offset:${groupId}:${partitionId}`,
  consumerRecovery: (groupId: string, memberId: string) => `recovery:${groupId}:${memberId}`,
  retrySchedule: (groupId: string, partitionId: string, offset: string) =>
    `retry:${groupId}:${partitionId}:${offset}`,
  dlqCount: (groupId: string) => `dlq:count:${groupId}`,
  topicMetadata: (topicId: string) => `cache:topic:id:${topicId}`,
  topicMetadataByName: (name: string) => `cache:topic:name:${name}`,
  consumerGroupMetadata: (groupId: string) => `cache:group:${groupId}`,
  partitionMetadata: (partitionId: string) => `cache:partition:${partitionId}`,
  partitionsByTopic: (topicId: string) => `cache:partitions:topic:${topicId}`,
  systemMetrics: () => 'metrics:system:snapshot',
  cacheStats: () => 'metrics:cache:stats',
  messageBuffer: (topic: string, partitionIndex: number) =>
    `buffer:${topic}:p${partitionIndex}`,
  activeConsumers: () => 'metrics:consumers:active',
  publishLatency: () => 'metrics:latency:publish',
  consumeLatency: () => 'metrics:latency:consume',
  messagesPerSecond: () => 'metrics:throughput:mps',
  topicSubscribers: (topic: string) => `pubsub:subscribers:${topic}`,
  messagesPublishedTotal: () => 'metrics:messages:published:total',
  messagesConsumedTotal: () => 'metrics:messages:consumed:total',
  apiResponseTime: () => 'metrics:latency:api',
} as const;

export const REDIS_CHANNELS = {
  MESSAGE_PUBLISHED: 'metrics:message_published',
  OFFSET_COMMITTED: 'metrics:offset_committed',
  topicMessage: (topic: string) => `stream:topic:${topic}`,
} as const;

export const REDIS_CACHE_TTL = {
  TOPIC_METADATA_SECONDS: 300,
  CONSUMER_GROUP_METADATA_SECONDS: 120,
  PARTITION_METADATA_SECONDS: 300,
  SYSTEM_METRICS_SECONDS: 30,
  MESSAGE_BUFFER_SECONDS: 3600,
} as const;

export interface OffsetCommittedEvent {
  type: 'OffsetCommitted';
  groupId: string;
  topic: string;
  partitionIndex: number;
  committedOffset: string;
  consumerLag: string;
}

export interface MessagePublishedEvent {
  type: 'MessagePublished';
  topic: string;
  topicId: string;
  partitionId: string;
  partitionIndex: number;
  offset: string;
  messageId: string;
  sizeBytes: number;
  producerId: string | null;
  ingestedAt: string;
}

export interface TopicMessageEvent {
  type: 'TopicMessage';
  topic: string;
  topicId: string;
  partitionId: string;
  partitionIndex: number;
  offset: string;
  messageId: string;
  key: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  contentType: string;
  correlationId: string | null;
  ingestedAt: string;
}

export interface SystemMetricsSnapshot {
  publishLatencyMs: { avg: number; p99: number; count: number };
  consumeLatencyMs: { avg: number; p99: number; count: number };
  apiResponseTimeMs: { avg: number; p99: number; count: number };
  cacheHitRate: number;
  cacheHits: number;
  cacheMisses: number;
  messagesPerSecond: number;
  messagesPublishedTotal: number;
  messagesConsumedTotal: number;
  activeConsumers: number;
  updatedAt: string;
}

export interface PlatformMetricsSnapshot {
  throughput: {
    messagesPerSecond: number;
    messagesPublishedTotal: number;
    messagesConsumedTotal: number;
  };
  latency: {
    publishMs: { avg: number; p99: number; count: number };
    consumeMs: { avg: number; p99: number; count: number };
    apiResponseMs: { avg: number; p99: number; count: number };
  };
  entities: {
    activeTopics: number;
    activeConsumerGroups: number;
    activeConsumers: number;
  };
  queues: {
    retryPending: number;
    dlqPending: number;
  };
  lag: {
    totalLag: string;
    partitionsLagging: number;
  };
  cache: {
    hitRate: number;
    hits: number;
    misses: number;
  };
  uptimeSeconds: number;
  updatedAt: string;
}

export interface LiveStreamEvent {
  type: 'MessagePublished' | 'MessageConsumed' | 'OffsetCommitted' | 'MetricsUpdate' | 'HealthUpdate';
  timestamp: string;
  payload: Record<string, unknown>;
}
