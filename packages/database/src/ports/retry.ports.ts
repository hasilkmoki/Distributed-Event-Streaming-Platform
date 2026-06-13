export type RetryRecordStatus = 'pending' | 'scheduled' | 'exhausted' | 'moved_to_dlq';
export type DlqMessageStatus = 'pending' | 'reprocessed' | 'deleted';

export interface RetryRecord {
  id: string;
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  messageId: bigint;
  messageOffset: bigint;
  memberId: string;
  retryCount: number;
  maxRetries: number;
  failureReason: string;
  lastFailureAt: Date;
  nextRetryAt: Date | null;
  status: RetryRecordStatus;
  originalPayload: Record<string, unknown>;
  messageKey: string | null;
  headers: Record<string, unknown>;
  contentType: string;
  correlationId: string | null;
  createdAt: Date;
  updatedAt: Date;
  topicName?: string;
  partitionIndex?: number;
}

export interface DeadLetterMessage {
  id: string;
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  originalMessageId: bigint;
  originalOffset: bigint;
  originalPayload: Record<string, unknown>;
  messageKey: string | null;
  headers: Record<string, unknown>;
  contentType: string;
  correlationId: string | null;
  failureReason: string;
  retryCount: number;
  lastFailureAt: Date;
  movedToDlqAt: Date;
  reprocessedAt: Date | null;
  reprocessCount: number;
  reprocessedMessageId: bigint | null;
  reprocessedOffset: bigint | null;
  status: DlqMessageStatus;
  deletedAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
  topicName?: string;
  partitionIndex?: number;
  groupSlug?: string;
}

export interface UpsertRetryRecordInput {
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  messageId: bigint;
  messageOffset: bigint;
  memberId: string;
  retryCount: number;
  maxRetries: number;
  failureReason: string;
  nextRetryAt: Date | null;
  status: RetryRecordStatus;
  originalPayload: Record<string, unknown>;
  messageKey: string | null;
  headers: Record<string, unknown>;
  contentType: string;
  correlationId: string | null;
}

export interface InsertDlqMessageInput {
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  originalMessageId: bigint;
  originalOffset: bigint;
  originalPayload: Record<string, unknown>;
  messageKey: string | null;
  headers: Record<string, unknown>;
  contentType: string;
  correlationId: string | null;
  failureReason: string;
  retryCount: number;
  lastFailureAt: Date;
}

export interface ListRetryRecordsOptions {
  consumerGroupId: string;
  memberId?: string;
  topicId?: string;
  status?: RetryRecordStatus[];
  limit?: number;
}

export interface ListDlqMessagesOptions {
  consumerGroupId?: string;
  topicId?: string;
  status?: DlqMessageStatus[];
  limit?: number;
  cursor?: string;
}

export interface RetryRepositoryPort {
  upsertRetryRecord(input: UpsertRetryRecordInput, client?: unknown): Promise<RetryRecord>;
  findRetryByGroupPartitionOffset(
    consumerGroupId: string,
    partitionId: string,
    messageOffset: bigint,
    client?: unknown,
  ): Promise<RetryRecord | null>;
  listRetryRecords(options: ListRetryRecordsOptions, client?: unknown): Promise<RetryRecord[]>;
  markMovedToDlq(retryRecordId: string, client?: unknown): Promise<void>;
  countPendingRetries(consumerGroupId: string, client?: unknown): Promise<number>;
}

export interface DlqRepositoryPort {
  insertDlqMessage(input: InsertDlqMessageInput, client?: unknown): Promise<DeadLetterMessage>;
  findById(id: string, client?: unknown): Promise<DeadLetterMessage | null>;
  listDlqMessages(options: ListDlqMessagesOptions, client?: unknown): Promise<{
    messages: DeadLetterMessage[];
    nextCursor: string | null;
    hasMore: boolean;
  }>;
  markReprocessed(
    id: string,
    reprocessedMessageId: bigint,
    reprocessedOffset: bigint,
    client?: unknown,
  ): Promise<DeadLetterMessage>;
  softDelete(id: string, client?: unknown): Promise<DeadLetterMessage>;
}
