import {
  ConflictError,
  ErrorCode,
  NotFoundError,
  type ConsumedMessage,
  type ConsumerMember,
  type PartitionAssignment,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type {
  ConsumerGroupRepository,
  MessageReadRepository,
  PartitionRepository,
  TopicRepository,
} from '@streamforge/database';
import type {
  AssignmentCacheRepository,
  MetricsService,
  PubSubService,
  SessionCacheRepository,
} from '@streamforge/redis';
import type { TopicMessageEvent } from '@streamforge/core';
import { PartitionAssignmentService } from '../consumer-groups/partition-assignment.service.js';
import { AcknowledgementService } from '../offsets/acknowledgement.service.js';
import { OffsetService } from '../offsets/offset.service.js';

export interface RegisterConsumerInput {
  groupId: string;
  memberId: string;
  clientId?: string;
  host?: string;
  sessionTimeoutMs?: number;
  maxPollIntervalMs?: number;
}

export interface RegisterConsumerResult {
  memberUuid: string;
  groupId: string;
  memberId: string;
  clientId: string | null;
  status: string;
  sessionTimeoutMs: number;
  registeredAt: Date;
}

export interface SubscribeConsumerInput {
  groupId: string;
  memberId: string;
  topics: string[];
}

export interface SubscribeConsumerResult {
  groupId: string;
  memberId: string;
  generationId: bigint;
  status: string;
  subscribedTopics: string[];
  assignment: Array<{
    topic: string;
    partitionId: string;
    partitionIndex: number;
    startingOffset: bigint;
  }>;
  updatedAt: Date;
}

export interface ConsumeMessagesInput {
  groupId: string;
  memberId: string;
  maxRecords: number;
  maxBytes: number;
}

export interface ConsumeMessagesResult {
  groupId: string;
  memberId: string;
  generationId: bigint;
  records: ConsumedMessage[];
  nextOffsets: Array<{
    topic: string;
    partitionIndex: number;
    nextOffset: bigint;
  }>;
}

export interface AcknowledgeMessagesInput {
  groupId: string;
  memberId: string;
  generationId?: bigint;
  offsets: Array<{
    topic: string;
    partition_index: number;
    offset: number;
  }>;
  metadata?: Record<string, unknown>;
}

export interface AcknowledgeMessagesResult {
  groupId: string;
  committed: Array<{
    topic: string;
    partitionId: string;
    partitionIndex: number;
    committedOffset: bigint;
    committedAt: Date;
  }>;
  consumerLag: Array<{
    topic: string;
    partitionIndex: number;
    lag: bigint;
  }>;
}

export class ConsumerService {
  constructor(
    private readonly consumerGroupRepository: ConsumerGroupRepository,
    private readonly messageReadRepository: MessageReadRepository,
    private readonly topicRepository: TopicRepository,
    private readonly partitionRepository: PartitionRepository,
    private readonly partitionAssignmentService: PartitionAssignmentService,
    private readonly acknowledgementService: AcknowledgementService,
    private readonly offsetService: OffsetService,
    private readonly sessionCache: SessionCacheRepository,
    private readonly assignmentCache: AssignmentCacheRepository,
    private readonly pubSubService: PubSubService,
    private readonly metricsService: MetricsService,
    private readonly logger: Logger,
  ) {}

  async registerConsumer(input: RegisterConsumerInput): Promise<RegisterConsumerResult> {
    let group = await this.consumerGroupRepository.findGroupByGroupId(input.groupId);

    if (!group) {
      group = await this.consumerGroupRepository.createGroup({
        groupId: input.groupId,
        sessionTimeoutMs: input.sessionTimeoutMs,
        maxPollIntervalMs: input.maxPollIntervalMs,
      });
      this.logger.info({ groupId: input.groupId }, 'Consumer group auto-created on register');
    }

    const existing = await this.consumerGroupRepository.findMember(input.groupId, input.memberId);
    if (existing) {
      throw new ConflictError(
        ErrorCode.MEMBER_ALREADY_EXISTS,
        `Member '${input.memberId}' already registered in group '${input.groupId}'`,
      );
    }

    const member = await this.consumerGroupRepository.createMember({
      consumerGroupId: group.id,
      memberId: input.memberId,
      clientId: input.clientId,
      host: input.host,
    });

    const ttlSeconds = Math.ceil(group.sessionTimeoutMs / 1000);
    await this.sessionCache.refreshMemberSession(member.id, ttlSeconds);

    this.logger.info(
      { groupId: input.groupId, memberId: input.memberId, memberUuid: member.id },
      'Consumer registered',
    );

    return {
      memberUuid: member.id,
      groupId: group.groupId,
      memberId: member.memberId,
      clientId: member.clientId,
      status: member.status,
      sessionTimeoutMs: group.sessionTimeoutMs,
      registeredAt: member.joinedAt,
    };
  }

  async subscribeToTopics(input: SubscribeConsumerInput): Promise<SubscribeConsumerResult> {
    const { group, member } = await this.resolveMember(input.groupId, input.memberId);

    const topicIds: string[] = [];
    const topicNames: string[] = [];

    for (const topicName of input.topics) {
      const topic = await this.topicRepository.findByName(topicName);
      if (!topic || !topic.isActive) {
        throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, `Topic '${topicName}' not found`);
      }
      topicIds.push(topic.id);
      topicNames.push(topic.name);
    }

    await this.consumerGroupRepository.updateMemberSubscription(member.id, topicIds);

    const rebalance = await this.partitionAssignmentService.rebalanceGroup(
      group.id,
      group.groupId,
      'member_subscribed',
    );

    const updatedMember = (await this.consumerGroupRepository.findMember(
      input.groupId,
      input.memberId,
    ))!;

    const assignments = await this.consumerGroupRepository.getAssignmentsForMember(
      updatedMember.id,
      rebalance.generationId,
    );

    await this.cacheAssignments(input.groupId, updatedMember, rebalance.generationId, assignments);

    for (const topicName of topicNames) {
      await this.pubSubService.registerTopicSubscriber(topicName, input.memberId);
    }

    await this.metricsService.incrementActiveConsumers(1);

    const assignmentWithOffsets = await this.buildAssignmentWithOffsets(
      group.groupId,
      assignments,
    );

    this.logger.info(
      {
        groupId: input.groupId,
        memberId: input.memberId,
        generationId: rebalance.generationId.toString(),
        partitionCount: assignments.length,
      },
      'Consumer subscribed and rebalanced',
    );

    return {
      groupId: input.groupId,
      memberId: input.memberId,
      generationId: rebalance.generationId,
      status: 'active',
      subscribedTopics: topicNames,
      assignment: assignmentWithOffsets,
      updatedAt: new Date(),
    };
  }

  async consumeMessages(input: ConsumeMessagesInput): Promise<ConsumeMessagesResult> {
    const started = Date.now();
    const { group, member } = await this.resolveMember(input.groupId, input.memberId);

    if (member.status !== 'active') {
      throw new ConflictError(
        ErrorCode.REBALANCE_IN_PROGRESS,
        'Consumer is not active; subscribe to topics first',
      );
    }

    const ttlSeconds = Math.ceil(group.sessionTimeoutMs / 1000);
    await this.sessionCache.refreshMemberSession(member.id, ttlSeconds);
    await this.consumerGroupRepository.updateMemberHeartbeat(member.id);

    const assignments = await this.getMemberAssignments(
      input.groupId,
      input.memberId,
      member,
      group.sessionTimeoutMs,
    );

    if (assignments.length === 0) {
      return {
        groupId: input.groupId,
        memberId: input.memberId,
        generationId: member.generationId,
        records: [],
        nextOffsets: [],
      };
    }

    const records: ConsumedMessage[] = [];
    const nextOffsets: ConsumeMessagesResult['nextOffsets'] = [];
    let remainingRecords = input.maxRecords;
    let remainingBytes = input.maxBytes;

    for (const assignment of assignments) {
      if (remainingRecords <= 0 || remainingBytes <= 0) break;

      const partition = await this.partitionRepository.findByTopicAndIndex(
        assignment.topicId,
        assignment.partitionIndex,
      );
      if (!partition) continue;

      const fromOffset = await this.offsetService.getFetchOffset(
        input.groupId,
        partition.id,
        partition.oldestOffset,
      );

      if (fromOffset >= partition.logEndOffset) {
        nextOffsets.push({
          topic: assignment.topicName,
          partitionIndex: assignment.partitionIndex,
          nextOffset: fromOffset,
        });
        continue;
      }

      const seenOffsets = new Set<string>();

      const buffered = await this.pubSubService.popDeliveryBuffer(
        assignment.topicName,
        assignment.partitionIndex,
        remainingRecords,
      );

      for (const event of buffered) {
        const offset = BigInt(event.offset);
        if (offset < fromOffset || seenOffsets.has(event.offset)) {
          continue;
        }

        const consumed = this.mapTopicMessageEvent(event);
        const payloadSize = Buffer.byteLength(JSON.stringify(consumed.payload), 'utf8');
        if (records.length > 0 && payloadSize > remainingBytes) {
          break;
        }

        records.push(consumed);
        seenOffsets.add(event.offset);
        remainingRecords--;
        remainingBytes -= payloadSize;

        if (remainingRecords <= 0 || remainingBytes <= 0) {
          break;
        }
      }

      if (remainingRecords <= 0 || remainingBytes <= 0) {
        const lastBufferedOffset =
          records.length > 0 ? records[records.length - 1]!.offset + 1n : fromOffset;
        nextOffsets.push({
          topic: assignment.topicName,
          partitionIndex: assignment.partitionIndex,
          nextOffset: lastBufferedOffset,
        });
        continue;
      }

      const batch = await this.messageReadRepository.fetchRange({
        partitionId: partition.id,
        fromOffset,
        maxRecords: remainingRecords,
        maxBytes: remainingBytes,
      });

      for (const row of batch) {
        if (seenOffsets.has(row.offset.toString())) {
          continue;
        }
        records.push({
          topic: assignment.topicName,
          partitionId: row.partitionId,
          partitionIndex: assignment.partitionIndex,
          offset: row.offset,
          messageId: row.id,
          key: row.messageKey,
          payload: row.payload,
          headers: row.headers,
          ingestedAt: row.ingestedAt,
          eventTimestamp: row.eventTimestamp,
        });
        remainingRecords--;
        remainingBytes -= Buffer.byteLength(JSON.stringify(row.payload), 'utf8');
      }

      const partitionRecords = records.filter(
        (record) =>
          record.topic === assignment.topicName &&
          record.partitionIndex === assignment.partitionIndex,
      );
      const nextOffset =
        partitionRecords.length > 0
          ? partitionRecords[partitionRecords.length - 1]!.offset + 1n
          : fromOffset;

      nextOffsets.push({
        topic: assignment.topicName,
        partitionIndex: assignment.partitionIndex,
        nextOffset,
      });
    }

    this.metricsService.recordConsumeLatency(Date.now() - started, records.length);

    this.logger.info(
      {
        groupId: input.groupId,
        memberId: input.memberId,
        recordCount: records.length,
      },
      'Messages consumed',
    );

    return {
      groupId: input.groupId,
      memberId: input.memberId,
      generationId: member.generationId,
      records,
      nextOffsets,
    };
  }

  async acknowledgeMessages(input: AcknowledgeMessagesInput): Promise<AcknowledgeMessagesResult> {
    const result = await this.acknowledgementService.acknowledge(input);

    return {
      groupId: result.groupId,
      committed: result.committed.map((item) => ({
        topic: item.topic,
        partitionId: item.partitionId,
        partitionIndex: item.partitionIndex,
        committedOffset: item.committedOffset,
        committedAt: item.committedAt,
      })),
      consumerLag: result.consumerLag,
    };
  }

  private async resolveMember(
    groupId: string,
    memberId: string,
  ): Promise<{ group: NonNullable<Awaited<ReturnType<ConsumerGroupRepository['findGroupByGroupId']>>>; member: ConsumerMember }> {
    const group = await this.consumerGroupRepository.findGroupByGroupId(groupId);
    if (!group || !group.isActive) {
      throw new NotFoundError(ErrorCode.GROUP_NOT_FOUND, `Consumer group '${groupId}' not found`);
    }

    const member = await this.consumerGroupRepository.findMember(groupId, memberId);
    if (!member) {
      throw new NotFoundError(
        ErrorCode.MEMBER_NOT_FOUND,
        `Member '${memberId}' not found in group '${groupId}'`,
      );
    }

    return { group, member };
  }

  private async getMemberAssignments(
    groupId: string,
    memberId: string,
    member: ConsumerMember,
    sessionTimeoutMs: number,
  ): Promise<PartitionAssignment[]> {
    const cached = await this.assignmentCache.getAssignment(groupId, memberId);
    if (cached && cached.generationId === member.generationId.toString()) {
      return cached.assignments;
    }

    const assignments = await this.consumerGroupRepository.getAssignmentsForMember(
      member.id,
      member.generationId,
    );

    await this.cacheAssignments(groupId, member, member.generationId, assignments, sessionTimeoutMs);
    return assignments;
  }

  private async cacheAssignments(
    groupId: string,
    member: ConsumerMember,
    generationId: bigint,
    assignments: PartitionAssignment[],
    sessionTimeoutMs = 30_000,
  ): Promise<void> {
    const ttlSeconds = Math.ceil(sessionTimeoutMs / 1000) * 2;
    await this.assignmentCache.setAssignment(groupId, member.memberId, {
      generationId: generationId.toString(),
      assignments,
      cachedAt: new Date().toISOString(),
    }, ttlSeconds);
  }

  private async buildAssignmentWithOffsets(
    groupId: string,
    assignments: PartitionAssignment[],
  ): Promise<SubscribeConsumerResult['assignment']> {
    const result: SubscribeConsumerResult['assignment'] = [];

    for (const assignment of assignments) {
      const partition = await this.partitionRepository.findByTopicAndIndex(
        assignment.topicId,
        assignment.partitionIndex,
      );
      if (!partition) continue;

      const startingOffset = await this.offsetService.getFetchOffset(
        groupId,
        partition.id,
        partition.oldestOffset,
      );

      result.push({
        topic: assignment.topicName,
        partitionId: partition.id,
        partitionIndex: assignment.partitionIndex,
        startingOffset,
      });
    }

    return result;
  }

  private mapTopicMessageEvent(event: TopicMessageEvent): ConsumedMessage {
    return {
      topic: event.topic,
      partitionId: event.partitionId,
      partitionIndex: event.partitionIndex,
      offset: BigInt(event.offset),
      messageId: BigInt(event.messageId),
      key: event.key,
      payload: event.payload,
      headers: event.headers,
      ingestedAt: new Date(event.ingestedAt),
      eventTimestamp: null,
    };
  }
}
