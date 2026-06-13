import {
  ErrorCode,
  NotFoundError,
  UnprocessableError,
  type OffsetCommittedEvent,
} from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type {
  ConsumerGroupRepository,
  ConsumerOffsetPosition,
  OffsetRepository,
  PartitionRepository,
  TopicRepository,
  TransactionManager,
} from '@streamforge/database';
import type { MetricsPubSubRepository, OffsetCacheRepository } from '@streamforge/redis';

export interface OffsetCommitEntry {
  topic: string;
  partitionIndex: number;
  offset: number;
}

export interface CommitOffsetsInput {
  groupId: string;
  memberId: string;
  offsets: OffsetCommitEntry[];
  metadata?: Record<string, unknown>;
  reason?: string;
}

export interface CommitOffsetsResult {
  groupId: string;
  committed: Array<{
    topic: string;
    partitionId: string;
    partitionIndex: number;
    committedOffset: bigint;
    committedAt: Date;
    wasUpdated: boolean;
  }>;
  consumerLag: Array<{
    topic: string;
    partitionIndex: number;
    lag: bigint;
  }>;
}

export interface ResetOffsetEntry {
  topic: string;
  partitionIndex: number;
  resetTo: 'earliest' | 'latest' | 'offset';
  offset?: number;
}

export interface ResetOffsetsInput {
  groupId: string;
  requestedBy: string;
  reason: string;
  partitions: ResetOffsetEntry[];
}

export interface ResetOffsetsResult {
  groupId: string;
  resetResults: Array<{
    topic: string;
    partitionIndex: number;
    previousOffset: string | null;
    newOffset: string;
    resetAt: string;
  }>;
}

export interface ConsumerOffsetsResult {
  groupId: string;
  memberId: string;
  generationId: string;
  offsets: ConsumerOffsetPosition[];
  recoveryReady: boolean;
}

export interface RecoveryPositionsResult {
  groupId: string;
  memberId: string;
  resumedFromCommitted: boolean;
  positions: Array<{
    topic: string;
    partitionIndex: number;
    partitionId: string;
    committedOffset: string;
    nextFetchOffset: string;
    logEndOffset: string;
    consumerLag: string;
  }>;
}

export class OffsetService {
  constructor(
    private readonly consumerGroupRepository: ConsumerGroupRepository,
    private readonly offsetRepository: OffsetRepository,
    private readonly topicRepository: TopicRepository,
    private readonly partitionRepository: PartitionRepository,
    private readonly transactionManager: TransactionManager,
    private readonly offsetCache: OffsetCacheRepository,
    private readonly metricsPubSub: MetricsPubSubRepository,
    private readonly logger: Logger,
  ) {}

  async commitOffsets(input: CommitOffsetsInput): Promise<CommitOffsetsResult> {
    const group = await this.requireGroup(input.groupId);
    const committed: CommitOffsetsResult['committed'] = [];
    const consumerLag: CommitOffsetsResult['consumerLag'] = [];

    await this.transactionManager.runInTransaction(async (client) => {
      for (const entry of input.offsets) {
        const topic = await this.topicRepository.findByName(entry.topic, client);
        if (!topic) {
          throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, `Topic '${entry.topic}' not found`);
        }

        const partition = await this.partitionRepository.findByTopicAndIndex(
          topic.id,
          entry.partitionIndex,
          client,
        );
        if (!partition) {
          throw new UnprocessableError(
            ErrorCode.INVALID_PARTITION,
            `Partition ${entry.partitionIndex} not found for topic '${entry.topic}'`,
          );
        }

        const newOffset = BigInt(entry.offset);

        if (newOffset > partition.logEndOffset) {
          throw new UnprocessableError(
            ErrorCode.OFFSET_OUT_OF_RANGE,
            `Commit offset ${newOffset} exceeds log end ${partition.logEndOffset}`,
          );
        }

        if (newOffset < partition.oldestOffset) {
          throw new UnprocessableError(
            ErrorCode.OFFSET_OUT_OF_RANGE,
            `Commit offset ${newOffset} is before oldest offset ${partition.oldestOffset}`,
          );
        }

        const result = await this.offsetRepository.commitOffsetAtomic(
          {
            consumerGroupId: group.id,
            topicId: topic.id,
            partitionId: partition.id,
            committedOffset: newOffset,
            committedByMemberId: input.memberId,
            committedMetadata: input.metadata,
          },
          client,
        );

        if (result.wasUpdated) {
          await this.offsetRepository.insertCommitHistory(
            {
              consumerGroupId: group.id,
              topicId: topic.id,
              partitionId: partition.id,
              previousOffset: result.previousOffset,
              newOffset,
              committedByMemberId: input.memberId,
              action: 'commit',
              reason: input.reason,
            },
            client,
          );
        }

        const lag = partition.logEndOffset - result.committed.committedOffset;
        committed.push({
          topic: entry.topic,
          partitionId: partition.id,
          partitionIndex: entry.partitionIndex,
          committedOffset: result.committed.committedOffset,
          committedAt: result.committed.committedAt,
          wasUpdated: result.wasUpdated,
        });
        consumerLag.push({
          topic: entry.topic,
          partitionIndex: entry.partitionIndex,
          lag,
        });

        if (result.wasUpdated) {
          await this.publishOffsetCommitted(
            input.groupId,
            entry.topic,
            entry.partitionIndex,
            result.committed.committedOffset,
            lag,
          );
          await this.offsetCache.setCommittedOffset(
            input.groupId,
            partition.id,
            result.committed.committedOffset,
            3600,
          );
        }
      }
    });

    this.logger.info(
      {
        groupId: input.groupId,
        memberId: input.memberId,
        committedCount: committed.length,
        updatedCount: committed.filter((item) => item.wasUpdated).length,
      },
      'Offsets committed atomically',
    );

    return { groupId: input.groupId, committed, consumerLag };
  }

  async resetOffsets(input: ResetOffsetsInput): Promise<ResetOffsetsResult> {
    const group = await this.requireGroup(input.groupId);
    const resetResults: ResetOffsetsResult['resetResults'] = [];

    await this.transactionManager.runInTransaction(async (client) => {
      for (const entry of input.partitions) {
        const topic = await this.topicRepository.findByName(entry.topic, client);
        if (!topic) {
          throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, `Topic '${entry.topic}' not found`);
        }

        const partition = await this.partitionRepository.findByTopicAndIndex(
          topic.id,
          entry.partitionIndex,
          client,
        );
        if (!partition) {
          throw new UnprocessableError(
            ErrorCode.INVALID_PARTITION,
            `Partition ${entry.partitionIndex} not found`,
          );
        }

        const existing = await this.offsetRepository.getCommittedOffset(
          group.id,
          partition.id,
          client,
        );

        let newOffset: bigint;
        switch (entry.resetTo) {
          case 'earliest':
            newOffset = partition.oldestOffset;
            break;
          case 'latest':
            newOffset = partition.logEndOffset;
            break;
          case 'offset':
            if (entry.offset === undefined) {
              throw new UnprocessableError(
                ErrorCode.VALIDATION_ERROR,
                'offset is required when reset_to is offset',
              );
            }
            newOffset = BigInt(entry.offset);
            break;
          default:
            throw new UnprocessableError(ErrorCode.VALIDATION_ERROR, 'Invalid reset_to value');
        }

        if (newOffset < partition.oldestOffset || newOffset > partition.logEndOffset) {
          throw new UnprocessableError(
            ErrorCode.OFFSET_OUT_OF_RANGE,
            `Reset offset ${newOffset} out of range [${partition.oldestOffset}, ${partition.logEndOffset}]`,
          );
        }

        const committed = await this.offsetRepository.resetOffset(
          {
            consumerGroupId: group.id,
            topicId: topic.id,
            partitionId: partition.id,
            newOffset,
            committedByMemberId: input.requestedBy,
            reason: input.reason,
          },
          client,
        );

        await this.offsetCache.setCommittedOffset(input.groupId, partition.id, newOffset, 3600);

        resetResults.push({
          topic: entry.topic,
          partitionIndex: entry.partitionIndex,
          previousOffset: existing?.committedOffset.toString() ?? null,
          newOffset: committed.committedOffset.toString(),
          resetAt: committed.committedAt.toISOString(),
        });
      }
    });

    this.logger.info(
      {
        groupId: input.groupId,
        requestedBy: input.requestedBy,
        resetCount: resetResults.length,
        reason: input.reason,
      },
      'Offsets reset',
    );

    return { groupId: input.groupId, resetResults };
  }

  async getConsumerOffsets(groupId: string, memberId: string): Promise<ConsumerOffsetsResult> {
    const group = await this.requireGroup(groupId);
    const member = await this.requireMember(groupId, memberId);

    const assignments = await this.consumerGroupRepository.getAssignmentsForMember(
      member.id,
      member.generationId,
    );

    const partitionIds = assignments.map((assignment) => assignment.partitionId);
    const offsets = await this.offsetRepository.getOffsetsForPartitions(group.id, partitionIds);

    return {
      groupId,
      memberId,
      generationId: member.generationId.toString(),
      offsets,
      recoveryReady: offsets.length > 0,
    };
  }

  async getRecoveryPositions(groupId: string, memberId: string): Promise<RecoveryPositionsResult> {
    const consumerOffsets = await this.getConsumerOffsets(groupId, memberId);

    const positions = consumerOffsets.offsets.map((offset) => ({
      topic: offset.topicName,
      partitionIndex: offset.partitionIndex,
      partitionId: offset.partitionId,
      committedOffset: offset.committedOffset.toString(),
      nextFetchOffset: offset.nextFetchOffset.toString(),
      logEndOffset: offset.logEndOffset.toString(),
      consumerLag: offset.consumerLag.toString(),
    }));

    await this.offsetCache.setRecoverySnapshot(groupId, memberId, positions, 3600);

    this.logger.info(
      {
        groupId,
        memberId,
        partitionCount: positions.length,
      },
      'Consumer recovery positions loaded from committed offsets',
    );

    return {
      groupId,
      memberId,
      resumedFromCommitted: true,
      positions,
    };
  }

  async getFetchOffset(
    groupId: string,
    partitionId: string,
    oldestOffset: bigint,
  ): Promise<bigint> {
    const group = await this.requireGroup(groupId);

    const cached = await this.offsetCache.getCommittedOffset(groupId, partitionId);
    if (cached !== null) {
      return cached;
    }

    const committed = await this.offsetRepository.getCommittedOffset(group.id, partitionId);
    return committed?.committedOffset ?? oldestOffset;
  }

  private async publishOffsetCommitted(
    groupId: string,
    topic: string,
    partitionIndex: number,
    committedOffset: bigint,
    lag: bigint,
  ): Promise<void> {
    const event: OffsetCommittedEvent = {
      type: 'OffsetCommitted',
      groupId,
      topic,
      partitionIndex,
      committedOffset: committedOffset.toString(),
      consumerLag: lag.toString(),
    };

    try {
      await this.metricsPubSub.publishOffsetCommitted(event);
    } catch (error) {
      this.logger.warn({ err: error }, 'Failed to publish offset committed event');
    }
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
