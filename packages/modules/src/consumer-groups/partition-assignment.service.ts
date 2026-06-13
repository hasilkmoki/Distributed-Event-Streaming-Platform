import type { ConsumerMember, Partition } from '@streamforge/core';
import type {
  ConsumerGroupRepository,
  CreateAssignmentInput,
  DbClient,
  PartitionRepository,
  TransactionManager,
} from '@streamforge/database';
import type { Logger } from '@streamforge/logging';

export type RebalanceReason =
  | 'member_joined'
  | 'member_left'
  | 'member_crashed'
  | 'member_subscribed'
  | 'admin';

export interface RebalanceResult {
  generationId: bigint;
  assignmentCount: number;
  memberCount: number;
  partitionCount: number;
}

export class PartitionAssignmentService {
  constructor(
    private readonly consumerGroupRepository: ConsumerGroupRepository,
    private readonly partitionRepository: PartitionRepository,
    private readonly transactionManager: TransactionManager,
    private readonly logger: Logger,
  ) {}

  assignPartitionsRoundRobin(
    members: ConsumerMember[],
    partitions: Partition[],
    consumerGroupId: string,
    generationId: bigint,
  ): CreateAssignmentInput[] {
    if (members.length === 0 || partitions.length === 0) {
      return [];
    }

    const sortedMembers = [...members].sort((a, b) => a.memberId.localeCompare(b.memberId));
    const sortedPartitions = [...partitions].sort((a, b) => {
      if (a.topicId !== b.topicId) {
        return a.topicId.localeCompare(b.topicId);
      }
      return a.partitionIndex - b.partitionIndex;
    });

    const assignments: CreateAssignmentInput[] = [];

    for (let partitionIndex = 0; partitionIndex < sortedPartitions.length; partitionIndex++) {
      const partition = sortedPartitions[partitionIndex]!;
      const member = sortedMembers[partitionIndex % sortedMembers.length]!;

      assignments.push({
        generationId,
        consumerGroupId,
        memberUuid: member.id,
        partitionId: partition.id,
      });
    }

    return assignments;
  }

  async rebalanceGroup(
    consumerGroupId: string,
    groupId: string,
    reason: RebalanceReason,
    client?: DbClient,
  ): Promise<RebalanceResult> {
    const runRebalance = async (dbClient: DbClient): Promise<RebalanceResult> => {
      await this.consumerGroupRepository.deactivateGenerations(consumerGroupId, dbClient);

      const generationId = await this.consumerGroupRepository.getNextGenerationId(
        consumerGroupId,
        dbClient,
      );

      await this.consumerGroupRepository.createGeneration(
        {
          consumerGroupId,
          generationId,
          rebalanceReason: reason,
        },
        dbClient,
      );

      const activeMembers = await this.consumerGroupRepository.listActiveMembers(
        consumerGroupId,
        dbClient,
      );
      const membersWithTopics = activeMembers.filter((m) => m.subscribedTopicIds.length > 0);

      const allTopicIds = new Set<string>();
      for (const member of membersWithTopics) {
        for (const topicId of member.subscribedTopicIds) {
          allTopicIds.add(topicId);
        }
      }

      const allPartitions: Partition[] = [];
      for (const topicId of allTopicIds) {
        const partitions = await this.partitionRepository.findByTopicId(topicId, dbClient);
        allPartitions.push(...partitions);
      }

      const assignmentInputs = this.assignPartitionsRoundRobin(
        membersWithTopics,
        allPartitions,
        consumerGroupId,
        generationId,
      );

      await this.consumerGroupRepository.createAssignments(assignmentInputs, dbClient);
      await this.consumerGroupRepository.activateGeneration(consumerGroupId, generationId, dbClient);

      for (const member of membersWithTopics) {
        await this.consumerGroupRepository.updateMemberStatus(
          member.id,
          'active',
          generationId,
          dbClient,
        );
      }

      this.logger.info(
        {
          groupId,
          generationId: generationId.toString(),
          reason,
          memberCount: membersWithTopics.length,
          partitionCount: allPartitions.length,
          assignmentCount: assignmentInputs.length,
        },
        'Consumer group rebalanced',
      );

      return {
        generationId,
        assignmentCount: assignmentInputs.length,
        memberCount: membersWithTopics.length,
        partitionCount: allPartitions.length,
      };
    };

    if (client) {
      return runRebalance(client);
    }

    return this.transactionManager.runInTransaction(runRebalance);
  }
}
