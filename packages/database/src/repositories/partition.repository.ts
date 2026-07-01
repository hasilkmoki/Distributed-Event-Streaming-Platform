import type { Partition } from '@streamforge/core';
import type pg from 'pg';
import { getClient, requireClient } from '../client/db-client.js';
import { wrapPgError } from '../errors/database.errors.js';
import type { PartitionRepositoryPort } from '../ports/repository.ports.js';

export interface PartitionRow {
  id: string;
  topic_id: string;
  partition_index: number;
  leader_broker_id: string | null;
  log_end_offset: string;
  message_count: string;
  oldest_offset: string;
  created_at: Date;
  updated_at: Date;
}

export function mapPartitionRow(row: PartitionRow): Partition {
  return {
    id: row.id,
    topicId: row.topic_id,
    partitionIndex: row.partition_index,
    leaderBrokerId: row.leader_broker_id,
    logEndOffset: BigInt(row.log_end_offset),
    messageCount: BigInt(row.message_count),
    oldestOffset: BigInt(row.oldest_offset),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

export class PartitionRepository implements PartitionRepositoryPort {
  constructor(private readonly pool: pg.Pool) {}

  async createForTopic(
    topicId: string,
    partitionCount: number,
    client?: unknown,
  ): Promise<Partition[]> {
    const db = getClient(this.pool, client);
    const partitions: Partition[] = [];

    for (let index = 0; index < partitionCount; index++) {
      const result = await db.query<PartitionRow>(
        `
          INSERT INTO partitions (topic_id, partition_index)
          VALUES ($1, $2)
          RETURNING *
        `,
        [topicId, index],
      );
      partitions.push(mapPartitionRow(result.rows[0]!));
    }

    return partitions;
  }

  async findByTopicId(topicId: string, client?: unknown): Promise<Partition[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<PartitionRow>(
      `
        SELECT * FROM partitions
        WHERE topic_id = $1
        ORDER BY partition_index ASC
      `,
      [topicId],
    );
    return result.rows.map(mapPartitionRow);
  }

  async findById(partitionId: string, client?: unknown): Promise<Partition | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<PartitionRow>(
      'SELECT * FROM partitions WHERE id = $1',
      [partitionId],
    );
    return result.rows[0] ? mapPartitionRow(result.rows[0]) : null;
  }

  async findByTopicAndIndex(
    topicId: string,
    partitionIndex: number,
    client?: unknown,
  ): Promise<Partition | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<PartitionRow>(
      `
        SELECT * FROM partitions
        WHERE topic_id = $1 AND partition_index = $2
      `,
      [topicId, partitionIndex],
    );
    return result.rows[0] ? mapPartitionRow(result.rows[0]) : null;
  }

  /**
   * Atomically assigns the next offset for a partition.
   * Must run inside a transaction — UPDATE acquires a row-level lock until COMMIT.
   */
  async lockAndIncrementOffset(partitionId: string, client: unknown): Promise<bigint> {
    const db = requireClient(client);

    try {
      const result = await db.query<{ assigned_offset: string }>(
        `
          UPDATE partitions
          SET log_end_offset = log_end_offset + 1,
              message_count = message_count + 1,
              updated_at = NOW()
          WHERE id = $1
          RETURNING (log_end_offset - 1)::text AS assigned_offset
        `,
        [partitionId],
      );

      if (!result.rows[0]) {
        throw new Error(`Partition not found: ${partitionId}`);
      }

      return BigInt(result.rows[0].assigned_offset);
    } catch (error) {
      throw wrapPgError(error, `Failed to increment offset for partition ${partitionId}`);
    }
  }
}
