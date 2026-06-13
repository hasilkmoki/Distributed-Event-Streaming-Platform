import {
  ConflictError,
  ErrorCode,
  ForbiddenError,
  NotFoundError,
  type PartitionAssignment,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type { ConsumerGroupRepository } from '@streamforge/database';
import type { AssignmentCacheRepository } from '@streamforge/redis';
import { OffsetService, type CommitOffsetsInput, type CommitOffsetsResult } from './offset.service.js';

export interface AcknowledgeInput {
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

export type AcknowledgeResult = CommitOffsetsResult;

export class AcknowledgementService {
  constructor(
    private readonly consumerGroupRepository: ConsumerGroupRepository,
    private readonly offsetService: OffsetService,
    private readonly assignmentCache: AssignmentCacheRepository,
    private readonly logger: Logger,
  ) {}

  /**
   * Acknowledges successful message processing.
   * Only commits offsets when processing succeeded — failures must not call this method.
   */
  async acknowledge(input: AcknowledgeInput): Promise<AcknowledgeResult> {
    await this.requireGroup(input.groupId);
    const member = await this.requireMember(input.groupId, input.memberId);

    if (input.generationId !== undefined && input.generationId !== member.generationId) {
      throw new ConflictError(
        ErrorCode.GENERATION_STALE,
        'Generation ID is stale; re-subscribe to get a new assignment',
      );
    }

    const assignments = await this.getMemberAssignments(input.groupId, input.memberId, member);

    this.validatePartitionOwnership(input.offsets, assignments);

    const commitInput: CommitOffsetsInput = {
      groupId: input.groupId,
      memberId: input.memberId,
      offsets: input.offsets.map((entry) => ({
        topic: entry.topic,
        partitionIndex: entry.partition_index,
        offset: entry.offset,
      })),
      metadata: input.metadata,
      reason: 'consumer_ack',
    };

    const result = await this.offsetService.commitOffsets(commitInput);

    this.logger.info(
      {
        groupId: input.groupId,
        memberId: input.memberId,
        ackCount: input.offsets.length,
      },
      'Messages acknowledged and offsets committed',
    );

    return result;
  }

  private validatePartitionOwnership(
    offsets: AcknowledgeInput['offsets'],
    assignments: PartitionAssignment[],
  ): void {
    const assignmentMap = new Map<string, PartitionAssignment>();
    for (const assignment of assignments) {
      assignmentMap.set(`${assignment.topicName}:${assignment.partitionIndex}`, assignment);
    }

    for (const entry of offsets) {
      const key = `${entry.topic}:${entry.partition_index}`;
      if (!assignmentMap.has(key)) {
        throw new ForbiddenError(
          ErrorCode.PARTITION_NOT_ASSIGNED,
          `Partition ${entry.partition_index} of topic '${entry.topic}' is not assigned to this consumer`,
        );
      }
    }
  }

  private async getMemberAssignments(
    groupId: string,
    memberId: string,
    member: Awaited<ReturnType<ConsumerGroupRepository['findMember']>>,
  ): Promise<PartitionAssignment[]> {
    if (!member) return [];

    const cached = await this.assignmentCache.getAssignment(groupId, memberId);
    if (cached && cached.generationId === member.generationId.toString()) {
      return cached.assignments;
    }

    return this.consumerGroupRepository.getAssignmentsForMember(member.id, member.generationId);
  }

  private async requireGroup(groupId: string) {
    const group = await this.consumerGroupRepository.findGroupByGroupId(groupId);
    if (!group || !group.isActive) {
      throw new NotFoundError(ErrorCode.GROUP_NOT_FOUND, `Consumer group '${groupId}' not found`);
    }
    return group;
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
}
