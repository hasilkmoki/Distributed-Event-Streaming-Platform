export { createPgPool, getPoolStats, type DbClient, type Queryable, type PgPoolOptions, type PoolStats } from './client/pg-pool.js';
export { getClient, requireClient, toBigInt, toOptionalBigInt } from './client/db-client.js';
export { DatabaseConnectionManager, type DatabaseConnectionOptions, type DatabaseHealthCheck } from './client/connection-manager.js';
export { TransactionManager, type TransactionOptions, type TransactionIsolationLevel } from './client/transaction-manager.js';
export {
  DatabaseError,
  DatabaseConnectionError,
  DatabaseQueryError,
  DatabaseUniqueViolationError,
  wrapPgError,
} from './errors/database.errors.js';
export { normalizeLimit, paginateRows, type PaginationOptions, type PaginatedResult } from './utils/pagination.js';
export { TopicRepository } from './repositories/topic.repository.js';
export { PartitionRepository, mapPartitionRow, type PartitionRow } from './repositories/partition.repository.js';
export { MessageRepository } from './repositories/message.repository.js';
export { MessagePersistenceRepository, type AtomicAppendResult } from './repositories/message-persistence.repository.js';
export { ConsumerGroupRepository } from './repositories/consumer-group.repository.js';
export { ConsumerGroupRepository as ConsumerRepository } from './repositories/consumer-group.repository.js';
export type { GroupStatusSnapshot } from './repositories/consumer-group.repository.js';
export { OffsetRepository } from './repositories/offset.repository.js';
export { MessageReadRepository } from './repositories/message-read.repository.js';
export { RetryRepository } from './repositories/retry.repository.js';
export { DlqRepository } from './repositories/dlq.repository.js';
export { MonitoringRepository } from './repositories/monitoring.repository.js';
export type { PlatformCounts, TopicMetricRow, ConsumerGroupMetricRow } from './repositories/monitoring.repository.js';
export type {
  TopicRepositoryPort,
  MessageRepositoryPort,
  PartitionRepositoryPort,
  CreateTopicInput,
  ListTopicsOptions,
  ListTopicsResult,
  AppendMessageInput,
  AppendMessageResult,
} from './ports/repository.ports.js';
export type {
  ConsumerRepositoryPort,
  OffsetRepositoryPort,
  MessageReadRepositoryPort,
  OffsetWithLag,
  ConsumerOffsetPosition,
  UpsertCommittedOffsetInput,
  ResetOffsetInput,
  CommitOffsetHistoryInput,
  FetchedMessageRow,
  CreateAssignmentInput,
} from './ports/consumer.ports.js';
export type {
  RetryRecord,
  DeadLetterMessage,
  RetryRecordStatus,
  DlqMessageStatus,
  RetryRepositoryPort,
  DlqRepositoryPort,
  UpsertRetryRecordInput,
  InsertDlqMessageInput,
  ListRetryRecordsOptions,
  ListDlqMessagesOptions,
} from './ports/retry.ports.js';
