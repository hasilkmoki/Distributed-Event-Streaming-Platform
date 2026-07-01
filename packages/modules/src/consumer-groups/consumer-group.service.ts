import {
  ConflictError,
  ErrorCode,
  NotFoundError,
  type ConsumerGroup,
  type PartitionAssignment,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type {
  ConsumerGroupRepository,
  GroupStatusSnapshot,
  OffsetRepository,
  PartitionRepository,
  TopicRepository,
} from '@streamforge/database';
import type { AssignmentCacheRepository, CacheService, SessionCacheRepository } from '@streamforge/redis';
import { PartitionAssignmentService } from './partition-assignment.service.js';

export interface CreateConsumerGroupInput {
  groupId: string;
  description?: string;
  sessionTimeoutMs?: number;
  maxPollIntervalMs?: number;
  assignmentStrategy?: string;
}

export interface CreateConsumerGroupResult {
  id: string;
  groupId: string;
  description: string | null;
  assignmentStrategy: string;
  sessionTimeoutMs: number;
  maxPollIntervalMs: number;
  createdAt: Date;
}

export interface JoinGroupInput {
  groupId: string;
  memberId: string;
  topics: string[];
  clientId?: string;
  host?: string;
}

export interface JoinGroupResult {
  groupId: string;
  memberId: string;
  memberUuid: string;
  generationId: bigint;
  status: string;
  subscribedTopics: string[];
  assignment: Array<{
    topic: string;
    partitionId: string;
    partitionIndex: number;
    startingOffset: bigint;
  }>;
  joinedAt: Date;
}

export interface LeaveGroupInput {
  groupId: string;
  memberId: string;
}

export interface LeaveGroupResult {
  groupId: string;
  memberId: string;
  leftAt: Date;
  rebalanceTriggered: boolean;
  newGenerationId: bigint | null;
}

export interface GroupStatusResult {
  groupId: string;
  description: string | null;
  assignmentStrategy: string;
  generationId: string | null;
  rebalanceStatus: string;
  membersActive: number;
  membersTotal: number;
  totalPartitionsAssigned: number;
  members: Array<{
    memberId: string;
    memberUuid: string;
    status: string;
    host: string | null;
    assignedPartitions: number;
    lastHeartbeatAt: string;
  }>;
  assignments: Array<{
    memberId: string;
    topic: string;
    partitionIndex: number;
    partitionId: string;
  }>;
  lagSummary: {
    totalLag: string;
    partitionsLagging: number;
  };
}

export class ConsumerGroupService {
  constructor(
    private readonly consumerGroupRepository: ConsumerGroupRepository,
    private readonly topicRepository: TopicRepository,
    private readonly offsetRepository: OffsetRepository,
    private readonly partitionRepository: PartitionRepository,
    private readonly partitionAssignmentService: PartitionAssignmentService,
    private readonly sessionCache: SessionCacheRepository,
    private readonly assignmentCache: AssignmentCacheRepository,
    private readonly cacheService: CacheService,
    private readonly logger: Logger,
  ) {}

  async createGroup(input: CreateConsumerGroupInput): Promise<CreateConsumerGroupResult> {
    const existing = await this.consumerGroupRepository.findGroupByGroupId(input.groupId);
    if (existing) {
      throw new ConflictError(
        ErrorCode.GROUP_ALREADY_EXISTS,
        `Consumer group '${input.groupId}' already exists`,
      );
    }

    const group = await this.consumerGroupRepository.createGroup({
      groupId: input.groupId,
      description: input.description,
      sessionTimeoutMs: input.sessionTimeoutMs,
      maxPollIntervalMs: input.maxPollIntervalMs,
      assignmentStrategy: input.assignmentStrategy ?? 'round_robin',
    });

    await this.cacheService.setConsumerGroup(group);

    this.logger.info({ groupId: group.groupId }, 'Consumer group created');

    return {
      id: group.id,
      groupId: group.groupId,
      description: group.description,
      assignmentStrategy: group.assignmentStrategy,
      sessionTimeoutMs: group.sessionTimeoutMs,
      maxPollIntervalMs: group.maxPollIntervalMs,
      createdAt: group.createdAt,
    };
  }

  async joinGroup(input: JoinGroupInput): Promise<JoinGroupResult> {
    const group = await this.requireGroup(input.groupId);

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

    let member = await this.consumerGroupRepository.findMember(input.groupId, input.memberId);

    if (!member) {
      member = await this.consumerGroupRepository.createMember({
        consumerGroupId: group.id,
        memberId: input.memberId,
        clientId: input.clientId,
        host: input.host,
      });
      this.logger.info(
        { groupId: input.groupId, memberId: input.memberId },
        'New member created on join',
      );
    }

    await this.consumerGroupRepository.updateMemberSubscription(member.id, topicIds);

    const ttlSeconds = Math.ceil(group.sessionTimeoutMs / 1000);
    await this.sessionCache.refreshMemberSession(member.id, ttlSeconds);

    const rebalance = await this.partitionAssignmentService.rebalanceGroup(
      group.id,
      group.groupId,
      'member_joined',
    );

    const updatedMember = (await this.consumerGroupRepository.findMember(
      input.groupId,
      input.memberId,
    ))!;

    const assignments = await this.consumerGroupRepository.getAssignmentsForMember(
      updatedMember.id,
      rebalance.generationId,
    );

    await this.cacheMemberAssignments(input.groupId, updatedMember.memberId, rebalance.generationId, assignments, group.sessionTimeoutMs);

    const assignmentWithOffsets = await this.buildAssignmentWithOffsets(group.id, assignments);

    return {
      groupId: input.groupId,
      memberId: input.memberId,
      memberUuid: updatedMember.id,
      generationId: rebalance.generationId,
      status: 'active',
      subscribedTopics: topicNames,
      assignment: assignmentWithOffsets,
      joinedAt: updatedMember.joinedAt,
    };
  }

  async leaveGroup(input: LeaveGroupInput): Promise<LeaveGroupResult> {
    const group = await this.requireGroup(input.groupId);
    const member = await this.requireMember(input.groupId, input.memberId);

    await this.consumerGroupRepository.leaveMember(member.id);
    await this.sessionCache.removeMemberSession(member.id);
    await this.assignmentCache.invalidateAssignment(input.groupId, input.memberId);

    const activeMembers = await this.consumerGroupRepository.listActiveMembers(group.id);
    const membersWithTopics = activeMembers.filter((m) => m.subscribedTopicIds.length > 0);

    let newGenerationId: bigint | null = null;

    if (membersWithTopics.length > 0) {
      const rebalance = await this.partitionAssignmentService.rebalanceGroup(
        group.id,
        group.groupId,
        'member_left',
      );
      newGenerationId = rebalance.generationId;

      for (const activeMember of membersWithTopics) {
        const memberAssignments = await this.consumerGroupRepository.getAssignmentsForMember(
          activeMember.id,
          rebalance.generationId,
        );
        await this.cacheMemberAssignments(
          input.groupId,
          activeMember.memberId,
          rebalance.generationId,
          memberAssignments,
          group.sessionTimeoutMs,
        );
      }
    }

    this.logger.info(
      { groupId: input.groupId, memberId: input.memberId },
      'Consumer left group',
    );

    return {
      groupId: input.groupId,
      memberId: input.memberId,
      leftAt: new Date(),
      rebalanceTriggered: membersWithTopics.length > 0,
      newGenerationId,
    };
  }

  async getGroupStatus(groupId: string): Promise<GroupStatusResult> {
    const group = await this.requireGroup(groupId);

    const evicted = await this.evictStaleMembers(group);
    if (evicted > 0) {
      const activeMembers = await this.consumerGroupRepository.listActiveMembers(group.id);
      const membersWithTopics = activeMembers.filter((m) => m.subscribedTopicIds.length > 0);
      if (membersWithTopics.length > 0) {
        const rebalance = await this.partitionAssignmentService.rebalanceGroup(
          group.id,
          group.groupId,
          'member_crashed',
        );
        for (const member of membersWithTopics) {
          const assignments = await this.consumerGroupRepository.getAssignmentsForMember(
            member.id,
            rebalance.generationId,
          );
          await this.cacheMemberAssignments(
            groupId,
            member.memberId,
            rebalance.generationId,
            assignments,
            group.sessionTimeoutMs,
          );
        }
      }
    }

    const snapshot = await this.consumerGroupRepository.getGroupStatusSnapshot(groupId);
    if (!snapshot) {
      throw new NotFoundError(ErrorCode.GROUP_NOT_FOUND, `Consumer group '${groupId}' not found`);
    }

    return this.mapStatusResult(snapshot);
  }

  async evictStaleMembers(group: ConsumerGroup): Promise<number> {
    const staleMembers = await this.consumerGroupRepository.findStaleMembers(
      group.id,
      group.sessionTimeoutMs,
    );

    let evictedCount = 0;

    for (const staleMember of staleMembers) {
      const isAlive = await this.sessionCache.isMemberAlive(staleMember.id);
      if (isAlive) {
        await this.consumerGroupRepository.updateMemberHeartbeat(staleMember.id);
        continue;
      }

      await this.consumerGroupRepository.leaveMember(staleMember.id);
      await this.sessionCache.removeMemberSession(staleMember.id);
      await this.assignmentCache.invalidateAssignment(group.groupId, staleMember.memberId);
      evictedCount++;

      this.logger.warn(
        {
          groupId: group.groupId,
          memberId: staleMember.memberId,
          lastHeartbeat: staleMember.lastHeartbeatAt.toISOString(),
        },
        'Stale consumer evicted (crash detected)',
      );
    }

    return evictedCount;
  }

  private async requireGroup(groupId: string): Promise<ConsumerGroup> {
    return this.cacheService.getOrSetConsumerGroup(groupId, async () => {
      const group = await this.consumerGroupRepository.findGroupByGroupId(groupId);
      if (!group || !group.isActive) {
        throw new NotFoundError(ErrorCode.GROUP_NOT_FOUND, `Consumer group '${groupId}' not found`);
      }
      return group;
    });
  }

  private async requireMember(groupId: string, memberId: string) {
    const member = await this.consumerGroupRepository.findMember(groupId, memberId);
    if (!member) {
      throw new NotFoundError(
        ErrorCode.MEMBER_NOT_FOUND,
        `Member '${memberId}' not found in group '${groupId}'`,
      );
    }
    return member;
  }

  private async cacheMemberAssignments(
    groupId: string,
    memberId: string,
    generationId: bigint,
    assignments: PartitionAssignment[],
    sessionTimeoutMs: number,
  ): Promise<void> {
    const ttlSeconds = Math.ceil(sessionTimeoutMs / 1000) * 2;
    await this.assignmentCache.setAssignment(
      groupId,
      memberId,
      {
        generationId: generationId.toString(),
        assignments,
        cachedAt: new Date().toISOString(),
      },
      ttlSeconds,
    );
  }

  private async buildAssignmentWithOffsets(
    consumerGroupId: string,
    assignments: PartitionAssignment[],
  ): Promise<JoinGroupResult['assignment']> {
    const result: JoinGroupResult['assignment'] = [];

    for (const assignment of assignments) {
      const partition = await this.partitionRepository.findByTopicAndIndex(
        assignment.topicId,
        assignment.partitionIndex,
      );
      const committed = await this.offsetRepository.getCommittedOffset(
        consumerGroupId,
        assignment.partitionId,
      );
      const startingOffset = committed?.committedOffset ?? partition?.oldestOffset ?? 0n;

      result.push({
        topic: assignment.topicName,
        partitionId: assignment.partitionId,
        partitionIndex: assignment.partitionIndex,
        startingOffset,
      });
    }

    return result;
  }

  private async mapStatusResult(snapshot: GroupStatusSnapshot): Promise<GroupStatusResult> {
    const memberIdByUuid = new Map(
      snapshot.members.map((m) => [m.memberUuid, m.memberId]),
    );

    const topicIds = [...new Set(snapshot.assignments.map((a) => a.topicId))];
    const offsets =
      topicIds.length > 0
        ? await this.offsetRepository.getOffsetsWithLag(snapshot.group.id, topicIds)
        : [];

    const lagByPartition = new Map(
      offsets.map((o) => [`${o.topicName}:${o.partitionIndex}`, o.consumerLag]),
    );

    let totalLag = 0n;
    let partitionsLagging = 0;

    for (const assignment of snapshot.assignments) {
      const lag = lagByPartition.get(`${assignment.topicName}:${assignment.partitionIndex}`) ?? 0n;
      totalLag += lag;
      if (lag > 0n) partitionsLagging++;
    }

    return {
      groupId: snapshot.group.groupId,
      description: snapshot.group.description,
      assignmentStrategy: snapshot.group.assignmentStrategy,
      generationId: snapshot.generationId?.toString() ?? null,
      rebalanceStatus: snapshot.rebalanceStatus,
      membersActive: snapshot.members.filter((m) => m.status === 'active').length,
      membersTotal: snapshot.members.length,
      totalPartitionsAssigned: snapshot.assignments.length,
      members: snapshot.members.map((m) => ({
        memberId: m.memberId,
        memberUuid: m.memberUuid,
        status: m.status,
        host: m.host,
        assignedPartitions: m.assignedPartitions,
        lastHeartbeatAt: m.lastHeartbeatAt.toISOString(),
      })),
      assignments: snapshot.assignments.map((a) => ({
        memberId: memberIdByUuid.get(a.memberUuid) ?? 'unknown',
        topic: a.topicName,
        partitionIndex: a.partitionIndex,
        partitionId: a.partitionId,
      })),
      lagSummary: {
        totalLag: totalLag.toString(),
        partitionsLagging,
      },
    };
  }
}
