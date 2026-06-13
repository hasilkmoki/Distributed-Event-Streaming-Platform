import type { Partition, Topic } from '@streamforge/core';

export interface CreateTopicInput {
  name: string;
  description?: string;
  partitionCount: number;
  replicationFactor?: number;
  retentionDays?: number;
  maxMessageBytes?: number;
  retryMaxAttempts?: number;
  retryBaseBackoffMs?: number;
  retryMaxBackoffMs?: number;
  cleanupPolicy?: string;
}

export interface ListTopicsOptions {
  limit: number;
  cursor?: string;
  isActive?: boolean;
  namePrefix?: string;
}

export interface ListTopicsResult {
  topics: Topic[];
  nextCursor: string | null;
  hasMore: boolean;
  totalCount: number;
}

export interface TopicRepositoryPort {
  create(input: CreateTopicInput, client?: unknown): Promise<{ topic: Topic; partitions: Partition[] }>;
  findByName(name: string, client?: unknown): Promise<Topic | null>;
  findById(id: string, client?: unknown): Promise<Topic | null>;
  list(options: ListTopicsOptions, client?: unknown): Promise<ListTopicsResult>;
  existsByName(name: string, client?: unknown): Promise<boolean>;
}

export interface AppendMessageInput {
  topicId: string;
  partitionId: string;
  messageKey: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  contentType: string;
  producerId: string | null;
  correlationId: string | null;
  eventTimestamp: Date | null;
  sizeBytes: number;
  checksum: string | null;
}

export interface AppendMessageResult {
  messageId: bigint;
  offset: bigint;
  ingestedAt: Date;
}

export interface MessageRepositoryPort {
  append(
    input: AppendMessageInput,
    assignedOffset: bigint,
    client: unknown,
  ): Promise<AppendMessageResult>;
}

export interface PartitionRepositoryPort {
  findByTopicId(topicId: string, client?: unknown): Promise<Partition[]>;
  findByTopicAndIndex(
    topicId: string,
    partitionIndex: number,
    client?: unknown,
  ): Promise<Partition | null>;
  lockAndIncrementOffset(partitionId: string, client: unknown): Promise<bigint>;
}
