import type {
  CreateConsumerGroupResult,
  GroupStatusResult,
  JoinGroupResult,
  LeaveGroupResult,
} from '@streamforge/modules';
import type {
  CreateConsumerGroupResponseDTO,
  GroupStatusResponseDTO,
  JoinGroupResponseDTO,
  LeaveGroupResponseDTO,
} from '@streamforge/dto';

export function toCreateConsumerGroupResponseDTO(
  result: CreateConsumerGroupResult,
): CreateConsumerGroupResponseDTO {
  return {
    id: result.id,
    group_id: result.groupId,
    description: result.description,
    assignment_strategy: result.assignmentStrategy,
    session_timeout_ms: result.sessionTimeoutMs,
    max_poll_interval_ms: result.maxPollIntervalMs,
    created_at: result.createdAt.toISOString(),
  };
}

export function toJoinGroupResponseDTO(result: JoinGroupResult): JoinGroupResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    member_uuid: result.memberUuid,
    generation_id: result.generationId.toString(),
    status: result.status,
    subscribed_topics: result.subscribedTopics,
    assignment: result.assignment.map((item) => ({
      topic: item.topic,
      partition_id: item.partitionId,
      partition_index: item.partitionIndex,
      starting_offset: item.startingOffset.toString(),
    })),
    joined_at: result.joinedAt.toISOString(),
  };
}

export function toLeaveGroupResponseDTO(result: LeaveGroupResult): LeaveGroupResponseDTO {
  return {
    group_id: result.groupId,
    member_id: result.memberId,
    left_at: result.leftAt.toISOString(),
    rebalance_triggered: result.rebalanceTriggered,
    new_generation_id: result.newGenerationId?.toString() ?? null,
  };
}

export function toGroupStatusResponseDTO(result: GroupStatusResult): GroupStatusResponseDTO {
  return {
    group_id: result.groupId,
    description: result.description,
    assignment_strategy: result.assignmentStrategy,
    generation_id: result.generationId,
    rebalance_status: result.rebalanceStatus,
    members_active: result.membersActive,
    members_total: result.membersTotal,
    total_partitions_assigned: result.totalPartitionsAssigned,
    members: result.members.map((m) => ({
      member_id: m.memberId,
      member_uuid: m.memberUuid,
      status: m.status,
      host: m.host,
      assigned_partitions: m.assignedPartitions,
      last_heartbeat_at: m.lastHeartbeatAt,
    })),
    assignments: result.assignments.map((a) => ({
      member_id: a.memberId,
      topic: a.topic,
      partition_index: a.partitionIndex,
      partition_id: a.partitionId,
    })),
    lag_summary: {
      total_lag: result.lagSummary.totalLag,
      partitions_lagging: result.lagSummary.partitionsLagging,
    },
  };
}
