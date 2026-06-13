import type { ConsumerMember, Partition } from '@streamforge/core';
import type { CreateAssignmentInput } from '@streamforge/database';

/** @deprecated Use PartitionAssignmentService.assignPartitionsRoundRobin */
export function assignPartitionsRange(
  members: ConsumerMember[],
  partitions: Partition[],
  consumerGroupId: string,
  generationId: bigint,
): CreateAssignmentInput[] {
  if (members.length === 0 || partitions.length === 0) return [];

  const sortedMembers = [...members].sort((a, b) => a.memberId.localeCompare(b.memberId));
  const sortedPartitions = [...partitions].sort((a, b) => a.partitionIndex - b.partitionIndex);
  const assignments: CreateAssignmentInput[] = [];
  const partitionsPerMember = Math.ceil(sortedPartitions.length / sortedMembers.length);

  for (let memberIndex = 0; memberIndex < sortedMembers.length; memberIndex++) {
    const member = sortedMembers[memberIndex]!;
    const start = memberIndex * partitionsPerMember;
    const end = Math.min(start + partitionsPerMember, sortedPartitions.length);

    for (let i = start; i < end; i++) {
      assignments.push({
        generationId,
        consumerGroupId,
        memberUuid: member.id,
        partitionId: sortedPartitions[i]!.id,
      });
    }
  }

  return assignments;
}
