import type { CommittedOffset } from '@streamforge/core';
import type pg from 'pg';
import type {
  CommitOffsetHistoryInput,
  ConsumerOffsetPosition,
  OffsetRepositoryPort,
  OffsetWithLag,
  ResetOffsetInput,
  UpsertCommittedOffsetInput,
} from '../ports/consumer.ports.js';

interface CommittedOffsetRow {
  id: string;
  consumer_group_id: string;
  topic_id: string;
  partition_id: string;
  committed_offset: string;
  committed_metadata: Record<string, unknown>;
  committed_by_member_id: string | null;
  committed_at: Date;
  updated_at: Date;
}

interface OffsetWithLagRow {
  topic_id: string;
  topic_name: string;
  partition_id: string;
  partition_index: number;
  committed_offset: string | null;
  log_end_offset: string;
  oldest_offset: string;
  consumer_lag: string;
  committed_at: Date | null;
  committed_by_member_id: string | null;
}

function getClient(pool: pg.Pool, client?: unknown): pg.Pool | pg.PoolClient {
  return (client as pg.PoolClient | undefined) ?? pool;
}

function mapOffsetRow(row: CommittedOffsetRow): CommittedOffset {
  return {
    id: row.id,
    consumerGroupId: row.consumer_group_id,
    topicId: row.topic_id,
    partitionId: row.partition_id,
    committedOffset: BigInt(row.committed_offset),
    committedMetadata: row.committed_metadata ?? {},
    committedByMemberId: row.committed_by_member_id,
    committedAt: row.committed_at,
    updatedAt: row.updated_at,
  };
}

function mapPositionRow(row: OffsetWithLagRow): ConsumerOffsetPosition {
  const committedOffset = row.committed_offset
    ? BigInt(row.committed_offset)
    : BigInt(row.oldest_offset);
  const logEndOffset = BigInt(row.log_end_offset);
  const oldestOffset = BigInt(row.oldest_offset);

  return {
    topicId: row.topic_id,
    topicName: row.topic_name,
    partitionId: row.partition_id,
    partitionIndex: row.partition_index,
    committedOffset,
    logEndOffset,
    oldestOffset,
    nextFetchOffset: committedOffset,
    consumerLag: BigInt(row.consumer_lag),
    committedAt: row.committed_at,
    committedByMemberId: row.committed_by_member_id,
  };
}

export class OffsetRepository implements OffsetRepositoryPort {
  constructor(private readonly pool: pg.Pool) {}

  async getCommittedOffset(
    consumerGroupId: string,
    partitionId: string,
    client?: unknown,
  ): Promise<CommittedOffset | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<CommittedOffsetRow>(
      `
        SELECT * FROM committed_offsets
        WHERE consumer_group_id = $1 AND partition_id = $2
      `,
      [consumerGroupId, partitionId],
    );
    return result.rows[0] ? mapOffsetRow(result.rows[0]) : null;
  }

  async getCommittedOffsetsForGroup(
    consumerGroupId: string,
    client?: unknown,
  ): Promise<CommittedOffset[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<CommittedOffsetRow>(
      'SELECT * FROM committed_offsets WHERE consumer_group_id = $1',
      [consumerGroupId],
    );
    return result.rows.map(mapOffsetRow);
  }

  async upsertCommittedOffset(
    input: UpsertCommittedOffsetInput,
    client?: unknown,
  ): Promise<CommittedOffset> {
    const result = await this.commitOffsetAtomic(input, client);
    return result.committed;
  }

  async commitOffsetAtomic(
    input: UpsertCommittedOffsetInput,
    client?: unknown,
  ): Promise<{ committed: CommittedOffset; previousOffset: bigint | null; wasUpdated: boolean }> {
    const db = getClient(this.pool, client);

    const existing = await this.getCommittedOffset(
      input.consumerGroupId,
      input.partitionId,
      db,
    );
    const previousOffset = existing?.committedOffset ?? null;

    if (previousOffset !== null && input.committedOffset < previousOffset) {
      return {
        committed: existing!,
        previousOffset,
        wasUpdated: false,
      };
    }

    if (previousOffset !== null && input.committedOffset === previousOffset) {
      return {
        committed: existing!,
        previousOffset,
        wasUpdated: false,
      };
    }

    const result = await db.query<CommittedOffsetRow>(
      `
        INSERT INTO committed_offsets (
          consumer_group_id, topic_id, partition_id,
          committed_offset, committed_by_member_id, committed_metadata
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (consumer_group_id, partition_id)
        DO UPDATE SET
          committed_offset = EXCLUDED.committed_offset,
          committed_by_member_id = EXCLUDED.committed_by_member_id,
          committed_metadata = EXCLUDED.committed_metadata,
          committed_at = NOW(),
          updated_at = NOW()
        WHERE committed_offsets.committed_offset < EXCLUDED.committed_offset
        RETURNING *
      `,
      [
        input.consumerGroupId,
        input.topicId,
        input.partitionId,
        input.committedOffset.toString(),
        input.committedByMemberId,
        JSON.stringify(input.committedMetadata ?? {}),
      ],
    );

    if (result.rows[0]) {
      return {
        committed: mapOffsetRow(result.rows[0]),
        previousOffset,
        wasUpdated: true,
      };
    }

    const current = await this.getCommittedOffset(input.consumerGroupId, input.partitionId, db);
    return {
      committed: current!,
      previousOffset,
      wasUpdated: false,
    };
  }

  async resetOffset(input: ResetOffsetInput, client?: unknown): Promise<CommittedOffset> {
    const db = getClient(this.pool, client);

    const existing = await this.getCommittedOffset(
      input.consumerGroupId,
      input.partitionId,
      db,
    );

    const result = await db.query<CommittedOffsetRow>(
      `
        INSERT INTO committed_offsets (
          consumer_group_id, topic_id, partition_id,
          committed_offset, committed_by_member_id, committed_metadata
        )
        VALUES ($1, $2, $3, $4, $5, '{}')
        ON CONFLICT (consumer_group_id, partition_id)
        DO UPDATE SET
          committed_offset = EXCLUDED.committed_offset,
          committed_by_member_id = EXCLUDED.committed_by_member_id,
          committed_at = NOW(),
          updated_at = NOW()
        RETURNING *
      `,
      [
        input.consumerGroupId,
        input.topicId,
        input.partitionId,
        input.newOffset.toString(),
        input.committedByMemberId,
      ],
    );

    const committed = mapOffsetRow(result.rows[0]!);

    await this.insertCommitHistory(
      {
        consumerGroupId: input.consumerGroupId,
        topicId: input.topicId,
        partitionId: input.partitionId,
        previousOffset: existing?.committedOffset ?? null,
        newOffset: input.newOffset,
        committedByMemberId: input.committedByMemberId,
        action: 'reset',
        reason: input.reason,
      },
      db,
    );

    return committed;
  }

  async insertCommitHistory(
    input: CommitOffsetHistoryInput,
    client?: unknown,
  ): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        INSERT INTO offset_commit_history (
          consumer_group_id, topic_id, partition_id,
          previous_offset, new_offset, committed_by_member_id,
          action, reason
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
      `,
      [
        input.consumerGroupId,
        input.topicId,
        input.partitionId,
        input.previousOffset?.toString() ?? null,
        input.newOffset.toString(),
        input.committedByMemberId,
        input.action,
        input.reason ?? null,
      ],
    );
  }

  async getOffsetsWithLag(
    consumerGroupId: string,
    topicIds?: string[],
    client?: unknown,
  ): Promise<OffsetWithLag[]> {
    const positions = await this.queryOffsetPositions(consumerGroupId, topicIds, undefined, client);
    return positions.map((position) => ({
      topicId: position.topicId,
      topicName: position.topicName,
      partitionId: position.partitionId,
      partitionIndex: position.partitionIndex,
      committedOffset: position.committedOffset,
      logEndOffset: position.logEndOffset,
      oldestOffset: position.oldestOffset,
      consumerLag: position.consumerLag,
      committedAt: position.committedAt,
      committedByMemberId: position.committedByMemberId,
    }));
  }

  async getOffsetsForPartitions(
    consumerGroupId: string,
    partitionIds: string[],
    client?: unknown,
  ): Promise<ConsumerOffsetPosition[]> {
    if (partitionIds.length === 0) return [];
    return this.queryOffsetPositions(consumerGroupId, undefined, partitionIds, client);
  }

  private async queryOffsetPositions(
    consumerGroupId: string,
    topicIds?: string[],
    partitionIds?: string[],
    client?: unknown,
  ): Promise<ConsumerOffsetPosition[]> {
    const db = getClient(this.pool, client);
    const params: unknown[] = [consumerGroupId];
    const filters: string[] = [];

    if (topicIds && topicIds.length > 0) {
      params.push(topicIds);
      filters.push(`AND p.topic_id = ANY($${params.length})`);
    }

    if (partitionIds && partitionIds.length > 0) {
      params.push(partitionIds);
      filters.push(`AND p.id = ANY($${params.length})`);
    }

    const filterClause = filters.join(' ');

    const result = await db.query<OffsetWithLagRow>(
      `
        SELECT
          p.topic_id,
          t.name AS topic_name,
          p.id AS partition_id,
          p.partition_index,
          co.committed_offset::text,
          p.log_end_offset::text,
          p.oldest_offset::text,
          GREATEST(p.log_end_offset - COALESCE(co.committed_offset, p.oldest_offset), 0)::text AS consumer_lag,
          co.committed_at,
          co.committed_by_member_id
        FROM partitions p
        JOIN topics t ON t.id = p.topic_id
        LEFT JOIN committed_offsets co
          ON co.partition_id = p.id AND co.consumer_group_id = $1
        WHERE t.is_active = TRUE
        ${filterClause}
        ORDER BY t.name ASC, p.partition_index ASC
      `,
      params,
    );

    return result.rows.map(mapPositionRow);
  }
}
