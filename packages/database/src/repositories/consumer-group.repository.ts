import type {
  ConsumerGroup,
  ConsumerMember,
  PartitionAssignment,
} from '@streamforge/core';
import type pg from 'pg';
import type {
  CreateAssignmentInput,
  CreateConsumerGroupInput,
  CreateGenerationInput,
  RegisterMemberInput,
} from '../ports/consumer.ports.js';

interface ConsumerGroupRow {
  id: string;
  group_id: string;
  description: string | null;
  offset_commit_mode: string;
  auto_commit_interval_ms: number | null;
  session_timeout_ms: number;
  max_poll_interval_ms: number;
  assignment_strategy: string;
  is_active: boolean;
  created_at: Date;
  updated_at: Date;
}

interface ConsumerMemberRow {
  id: string;
  consumer_group_id: string;
  member_id: string;
  client_id: string | null;
  host: string | null;
  subscribed_topic_ids: string[];
  generation_id: string;
  status: string;
  last_heartbeat_at: Date;
  joined_at: Date;
  left_at: Date | null;
}

interface AssignmentRow {
  generation_id: string;
  consumer_group_id: string;
  member_uuid: string;
  member_id: string;
  partition_id: string;
  topic_id: string;
  topic_name: string;
  partition_index: number;
  assigned_at: Date;
}

interface GroupMemberStatusRow {
  member_uuid: string;
  member_id: string;
  client_id: string | null;
  host: string | null;
  status: string;
  generation_id: string;
  last_heartbeat_at: Date;
  joined_at: Date;
  assigned_partitions: string;
}

export interface GroupStatusSnapshot {
  group: ConsumerGroup;
  generationId: bigint | null;
  rebalanceStatus: string;
  members: Array<{
    memberUuid: string;
    memberId: string;
    clientId: string | null;
    host: string | null;
    status: string;
    generationId: bigint;
    lastHeartbeatAt: Date;
    joinedAt: Date;
    assignedPartitions: number;
  }>;
  assignments: PartitionAssignment[];
}

function getClient(pool: pg.Pool, client?: unknown): pg.Pool | pg.PoolClient {
  return (client as pg.PoolClient | undefined) ?? pool;
}

function mapGroupRow(row: ConsumerGroupRow): ConsumerGroup {
  return {
    id: row.id,
    groupId: row.group_id,
    description: row.description,
    offsetCommitMode: row.offset_commit_mode,
    autoCommitIntervalMs: row.auto_commit_interval_ms,
    sessionTimeoutMs: row.session_timeout_ms,
    maxPollIntervalMs: row.max_poll_interval_ms,
    assignmentStrategy: row.assignment_strategy,
    isActive: row.is_active,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function mapMemberRow(row: ConsumerMemberRow): ConsumerMember {
  return {
    id: row.id,
    consumerGroupId: row.consumer_group_id,
    memberId: row.member_id,
    clientId: row.client_id,
    host: row.host,
    subscribedTopicIds: row.subscribed_topic_ids ?? [],
    generationId: BigInt(row.generation_id),
    status: row.status,
    lastHeartbeatAt: row.last_heartbeat_at,
    joinedAt: row.joined_at,
    leftAt: row.left_at,
  };
}

function mapAssignmentRow(row: AssignmentRow): PartitionAssignment {
  return {
    generationId: BigInt(row.generation_id),
    consumerGroupId: row.consumer_group_id,
    memberUuid: row.member_uuid,
    partitionId: row.partition_id,
    topicId: row.topic_id,
    topicName: row.topic_name,
    partitionIndex: row.partition_index,
    assignedAt: row.assigned_at,
  };
}

export class ConsumerGroupRepository {
  constructor(private readonly pool: pg.Pool) {}

  async createGroup(input: CreateConsumerGroupInput, client?: unknown): Promise<ConsumerGroup> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerGroupRow>(
      `
        INSERT INTO consumer_groups (
          group_id, description, session_timeout_ms, max_poll_interval_ms, assignment_strategy
        )
        VALUES ($1, $2, $3, $4, $5)
        RETURNING *
      `,
      [
        input.groupId,
        input.description ?? null,
        input.sessionTimeoutMs ?? 30_000,
        input.maxPollIntervalMs ?? 300_000,
        input.assignmentStrategy ?? 'round_robin',
      ],
    );
    return mapGroupRow(result.rows[0]!);
  }

  async findGroupByGroupId(groupId: string, client?: unknown): Promise<ConsumerGroup | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerGroupRow>(
      'SELECT * FROM consumer_groups WHERE group_id = $1',
      [groupId],
    );
    return result.rows[0] ? mapGroupRow(result.rows[0]) : null;
  }

  async findGroupById(id: string, client?: unknown): Promise<ConsumerGroup | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerGroupRow>(
      'SELECT * FROM consumer_groups WHERE id = $1',
      [id],
    );
    return result.rows[0] ? mapGroupRow(result.rows[0]) : null;
  }

  async createMember(input: RegisterMemberInput, client?: unknown): Promise<ConsumerMember> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerMemberRow>(
      `
        INSERT INTO consumer_group_members (
          consumer_group_id, member_id, client_id, host, status
        )
        VALUES ($1, $2, $3, $4, 'joining')
        RETURNING *
      `,
      [input.consumerGroupId, input.memberId, input.clientId ?? null, input.host ?? null],
    );
    return mapMemberRow(result.rows[0]!);
  }

  async findMember(
    groupId: string,
    memberId: string,
    client?: unknown,
  ): Promise<ConsumerMember | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerMemberRow>(
      `
        SELECT m.*
        FROM consumer_group_members m
        JOIN consumer_groups g ON g.id = m.consumer_group_id
        WHERE g.group_id = $1 AND m.member_id = $2 AND m.left_at IS NULL
      `,
      [groupId, memberId],
    );
    return result.rows[0] ? mapMemberRow(result.rows[0]) : null;
  }

  async findMemberByUuid(memberUuid: string, client?: unknown): Promise<ConsumerMember | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerMemberRow>(
      'SELECT * FROM consumer_group_members WHERE id = $1 AND left_at IS NULL',
      [memberUuid],
    );
    return result.rows[0] ? mapMemberRow(result.rows[0]) : null;
  }

  async leaveMember(memberUuid: string, client?: unknown): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        UPDATE consumer_group_members
        SET status = 'dead', left_at = NOW(), last_heartbeat_at = NOW()
        WHERE id = $1 AND left_at IS NULL
      `,
      [memberUuid],
    );
  }

  async updateMemberStatus(
    memberUuid: string,
    status: string,
    generationId: bigint,
    client?: unknown,
  ): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        UPDATE consumer_group_members
        SET status = $2, generation_id = $3, last_heartbeat_at = NOW()
        WHERE id = $1
      `,
      [memberUuid, status, generationId.toString()],
    );
  }

  async updateMemberSubscription(
    memberUuid: string,
    subscribedTopicIds: string[],
    client?: unknown,
  ): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        UPDATE consumer_group_members
        SET subscribed_topic_ids = $2, last_heartbeat_at = NOW()
        WHERE id = $1
      `,
      [memberUuid, subscribedTopicIds],
    );
  }

  async updateMemberHeartbeat(memberUuid: string, client?: unknown): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      'UPDATE consumer_group_members SET last_heartbeat_at = NOW() WHERE id = $1',
      [memberUuid],
    );
  }

  async listActiveMembers(consumerGroupId: string, client?: unknown): Promise<ConsumerMember[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerMemberRow>(
      `
        SELECT * FROM consumer_group_members
        WHERE consumer_group_id = $1
          AND status IN ('joining', 'active', 'rebalancing')
          AND left_at IS NULL
        ORDER BY joined_at ASC
      `,
      [consumerGroupId],
    );
    return result.rows.map(mapMemberRow);
  }

  async findStaleMembers(
    consumerGroupId: string,
    sessionTimeoutMs: number,
    client?: unknown,
  ): Promise<ConsumerMember[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<ConsumerMemberRow>(
      `
        SELECT * FROM consumer_group_members
        WHERE consumer_group_id = $1
          AND left_at IS NULL
          AND status IN ('joining', 'active', 'rebalancing')
          AND last_heartbeat_at < NOW() - ($2::text || ' milliseconds')::interval
        ORDER BY joined_at ASC
      `,
      [consumerGroupId, sessionTimeoutMs],
    );
    return result.rows.map(mapMemberRow);
  }

  async deactivateGenerations(consumerGroupId: string, client?: unknown): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        UPDATE consumer_group_generations
        SET is_active = FALSE
        WHERE consumer_group_id = $1 AND is_active = TRUE
      `,
      [consumerGroupId],
    );
  }

  async createGeneration(input: CreateGenerationInput, client?: unknown): Promise<bigint> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        INSERT INTO consumer_group_generations (
          consumer_group_id, generation_id, is_active, rebalance_reason
        )
        VALUES ($1, $2, FALSE, $3)
      `,
      [input.consumerGroupId, input.generationId.toString(), input.rebalanceReason],
    );
    return input.generationId;
  }

  async activateGeneration(
    consumerGroupId: string,
    generationId: bigint,
    client?: unknown,
  ): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        UPDATE consumer_group_generations
        SET is_active = TRUE, completed_at = NOW()
        WHERE consumer_group_id = $1 AND generation_id = $2
      `,
      [consumerGroupId, generationId.toString()],
    );
  }

  async getActiveGeneration(consumerGroupId: string, client?: unknown): Promise<bigint | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<{ generation_id: string }>(
      `
        SELECT generation_id FROM consumer_group_generations
        WHERE consumer_group_id = $1 AND is_active = TRUE
        ORDER BY generation_id DESC
        LIMIT 1
      `,
      [consumerGroupId],
    );
    return result.rows[0] ? BigInt(result.rows[0].generation_id) : null;
  }

  async getNextGenerationId(consumerGroupId: string, client?: unknown): Promise<bigint> {
    const db = getClient(this.pool, client);
    const result = await db.query<{ max_gen: string | null }>(
      `
        SELECT MAX(generation_id)::text AS max_gen
        FROM consumer_group_generations
        WHERE consumer_group_id = $1
      `,
      [consumerGroupId],
    );
    const current = result.rows[0]?.max_gen ? BigInt(result.rows[0].max_gen) : 0n;
    return current + 1n;
  }

  async createAssignments(inputs: CreateAssignmentInput[], client?: unknown): Promise<void> {
    if (inputs.length === 0) return;
    const db = getClient(this.pool, client);

    for (const input of inputs) {
      await db.query(
        `
          INSERT INTO partition_assignments (
            generation_id, consumer_group_id, member_uuid, partition_id
          )
          VALUES ($1, $2, $3, $4)
        `,
        [
          input.generationId.toString(),
          input.consumerGroupId,
          input.memberUuid,
          input.partitionId,
        ],
      );
    }
  }

  async getAssignmentsForMember(
    memberUuid: string,
    generationId: bigint,
    client?: unknown,
  ): Promise<PartitionAssignment[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<AssignmentRow>(
      `
        SELECT
          pa.generation_id,
          pa.consumer_group_id,
          pa.member_uuid,
          m.member_id,
          pa.partition_id,
          p.topic_id,
          t.name AS topic_name,
          p.partition_index,
          pa.assigned_at
        FROM partition_assignments pa
        JOIN consumer_group_members m ON m.id = pa.member_uuid
        JOIN partitions p ON p.id = pa.partition_id
        JOIN topics t ON t.id = p.topic_id
        WHERE pa.member_uuid = $1 AND pa.generation_id = $2
        ORDER BY t.name ASC, p.partition_index ASC
      `,
      [memberUuid, generationId.toString()],
    );
    return result.rows.map(mapAssignmentRow);
  }

  async getAssignmentsForGroup(
    consumerGroupId: string,
    generationId: bigint,
    client?: unknown,
  ): Promise<PartitionAssignment[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<AssignmentRow>(
      `
        SELECT
          pa.generation_id,
          pa.consumer_group_id,
          pa.member_uuid,
          m.member_id,
          pa.partition_id,
          p.topic_id,
          t.name AS topic_name,
          p.partition_index,
          pa.assigned_at
        FROM partition_assignments pa
        JOIN consumer_group_members m ON m.id = pa.member_uuid
        JOIN partitions p ON p.id = pa.partition_id
        JOIN topics t ON t.id = p.topic_id
        WHERE pa.consumer_group_id = $1 AND pa.generation_id = $2
        ORDER BY t.name ASC, p.partition_index ASC
      `,
      [consumerGroupId, generationId.toString()],
    );
    return result.rows.map(mapAssignmentRow);
  }

  async getGroupStatusSnapshot(groupId: string, client?: unknown): Promise<GroupStatusSnapshot | null> {
    const db = getClient(this.pool, client);
    const group = await this.findGroupByGroupId(groupId, client);
    if (!group) return null;

    const generationId = await this.getActiveGeneration(group.id, client);

    const membersResult = await db.query<GroupMemberStatusRow>(
      `
        SELECT
          m.id AS member_uuid,
          m.member_id,
          m.client_id,
          m.host,
          m.status,
          m.generation_id,
          m.last_heartbeat_at,
          m.joined_at,
          COALESCE(COUNT(pa.id), 0)::text AS assigned_partitions
        FROM consumer_group_members m
        LEFT JOIN partition_assignments pa
          ON pa.member_uuid = m.id
          AND pa.generation_id = $2
        WHERE m.consumer_group_id = $1 AND m.left_at IS NULL
        GROUP BY m.id, m.member_id, m.client_id, m.host, m.status,
                 m.generation_id, m.last_heartbeat_at, m.joined_at
        ORDER BY m.joined_at ASC
      `,
      [group.id, generationId?.toString() ?? '0'],
    );

    const assignments = generationId
      ? await this.getAssignmentsForGroup(group.id, generationId, client)
      : [];

    const rebalanceStatus = generationId ? 'stable' : 'pending';

    return {
      group,
      generationId,
      rebalanceStatus,
      members: membersResult.rows.map((row) => ({
        memberUuid: row.member_uuid,
        memberId: row.member_id,
        clientId: row.client_id,
        host: row.host,
        status: row.status,
        generationId: BigInt(row.generation_id),
        lastHeartbeatAt: row.last_heartbeat_at,
        joinedAt: row.joined_at,
        assignedPartitions: Number(row.assigned_partitions),
      })),
      assignments,
    };
  }
}
