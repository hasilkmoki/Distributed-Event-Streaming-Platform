import type {
  CommittedOffset,
  ConsumerGroup,
  ConsumerMember,
  PartitionAssignment,
} from '@streamforge/core';

export interface CreateConsumerGroupInput {
  groupId: string;
  description?: string;
  sessionTimeoutMs?: number;
  maxPollIntervalMs?: number;
  assignmentStrategy?: string;
}

export interface RegisterMemberInput {
  consumerGroupId: string;
  memberId: string;
  clientId?: string;
  host?: string;
}

export interface UpdateMemberSubscriptionInput {
  memberUuid: string;
  subscribedTopicIds: string[];
}

export interface CreateGenerationInput {
  consumerGroupId: string;
  generationId: bigint;
  rebalanceReason: string;
}

export interface CreateAssignmentInput {
  generationId: bigint;
  consumerGroupId: string;
  memberUuid: string;
  partitionId: string;
}

export interface ConsumerRepositoryPort {
  createGroup(input: CreateConsumerGroupInput, client?: unknown): Promise<ConsumerGroup>;
  findGroupByGroupId(groupId: string, client?: unknown): Promise<ConsumerGroup | null>;
  findGroupById(id: string, client?: unknown): Promise<ConsumerGroup | null>;

  createMember(input: RegisterMemberInput, client?: unknown): Promise<ConsumerMember>;
  findMember(groupId: string, memberId: string, client?: unknown): Promise<ConsumerMember | null>;
  findMemberByUuid(memberUuid: string, client?: unknown): Promise<ConsumerMember | null>;
  updateMemberStatus(
    memberUuid: string,
    status: string,
    generationId: bigint,
    client?: unknown,
  ): Promise<void>;
  updateMemberSubscription(
    memberUuid: string,
    subscribedTopicIds: string[],
    client?: unknown,
  ): Promise<void>;
  updateMemberHeartbeat(memberUuid: string, client?: unknown): Promise<void>;
  listActiveMembers(consumerGroupId: string, client?: unknown): Promise<ConsumerMember[]>;

  deactivateGenerations(consumerGroupId: string, client?: unknown): Promise<void>;
  createGeneration(input: CreateGenerationInput, client?: unknown): Promise<bigint>;
  activateGeneration(consumerGroupId: string, generationId: bigint, client?: unknown): Promise<void>;
  getActiveGeneration(consumerGroupId: string, client?: unknown): Promise<bigint | null>;

  createAssignments(inputs: CreateAssignmentInput[], client?: unknown): Promise<void>;
  getAssignmentsForMember(
    memberUuid: string,
    generationId: bigint,
    client?: unknown,
  ): Promise<PartitionAssignment[]>;
  getAssignmentsForGroup(
    consumerGroupId: string,
    generationId: bigint,
    client?: unknown,
  ): Promise<PartitionAssignment[]>;
}

export interface UpsertCommittedOffsetInput {
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  committedOffset: bigint;
  committedByMemberId: string;
  committedMetadata?: Record<string, unknown>;
}

export interface OffsetWithLag {
  topicId: string;
  topicName: string;
  partitionId: string;
  partitionIndex: number;
  committedOffset: bigint;
  logEndOffset: bigint;
  oldestOffset: bigint;
  consumerLag: bigint;
  committedAt: Date | null;
  committedByMemberId: string | null;
}

export interface CommitOffsetHistoryInput {
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  previousOffset: bigint | null;
  newOffset: bigint;
  committedByMemberId: string | null;
  action: 'commit' | 'reset';
  reason?: string;
}

export interface ResetOffsetInput {
  consumerGroupId: string;
  topicId: string;
  partitionId: string;
  newOffset: bigint;
  committedByMemberId: string;
  reason: string;
}

export interface ConsumerOffsetPosition {
  topicId: string;
  topicName: string;
  partitionId: string;
  partitionIndex: number;
  committedOffset: bigint;
  logEndOffset: bigint;
  oldestOffset: bigint;
  nextFetchOffset: bigint;
  consumerLag: bigint;
  committedAt: Date | null;
  committedByMemberId: string | null;
}

export interface OffsetRepositoryPort {
  getCommittedOffset(
    consumerGroupId: string,
    partitionId: string,
    client?: unknown,
  ): Promise<CommittedOffset | null>;
  getCommittedOffsetsForGroup(
    consumerGroupId: string,
    client?: unknown,
  ): Promise<CommittedOffset[]>;
  upsertCommittedOffset(input: UpsertCommittedOffsetInput, client?: unknown): Promise<CommittedOffset>;
  commitOffsetAtomic(
    input: UpsertCommittedOffsetInput,
    client?: unknown,
  ): Promise<{ committed: CommittedOffset; previousOffset: bigint | null; wasUpdated: boolean }>;
  resetOffset(input: ResetOffsetInput, client?: unknown): Promise<CommittedOffset>;
  insertCommitHistory(input: CommitOffsetHistoryInput, client?: unknown): Promise<void>;
  getOffsetsWithLag(
    consumerGroupId: string,
    topicIds?: string[],
    client?: unknown,
  ): Promise<OffsetWithLag[]>;
  getOffsetsForPartitions(
    consumerGroupId: string,
    partitionIds: string[],
    client?: unknown,
  ): Promise<ConsumerOffsetPosition[]>;
}

export interface FetchMessagesInput {
  partitionId: string;
  fromOffset: bigint;
  maxRecords: number;
  maxBytes: number;
}

export interface FetchedMessageRow {
  id: bigint;
  topicId: string;
  partitionId: string;
  offset: bigint;
  messageKey: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  contentType: string;
  ingestedAt: Date;
  eventTimestamp: Date | null;
}

export interface MessageReadRepositoryPort {
  fetchRange(input: FetchMessagesInput, client?: unknown): Promise<FetchedMessageRow[]>;
  findByPartitionOffset(
    partitionId: string,
    offset: bigint,
    client?: unknown,
  ): Promise<FetchedMessageRow | null>;
}
