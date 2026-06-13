export { createPgPool, type DbClient, type Queryable } from './client/pg-pool.js';
export { TransactionManager } from './client/transaction-manager.js';
export {
  TopicRepository,
  PartitionRepository,
} from './repositories/topic.repository.js';
export { MessageRepository } from './repositories/message.repository.js';
export { ConsumerGroupRepository } from './repositories/consumer-group.repository.js';
export { ConsumerGroupRepository as ConsumerRepository } from './repositories/consumer-group.repository.js';
export type { GroupStatusSnapshot } from './repositories/consumer-group.repository.js';
export { OffsetRepository } from './repositories/offset.repository.js';
export { MessageReadRepository } from './repositories/message-read.repository.js';
export { RetryRepository } from './repositories/retry.repository.js';
export { DlqRepository } from './repositories/dlq.repository.js';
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
