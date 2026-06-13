import type { Partition, Topic } from '@streamforge/core';
import type pg from 'pg';
import type {
  CreateTopicInput,
  ListTopicsOptions,
  ListTopicsResult,
  TopicRepositoryPort,
} from '../ports/repository.ports.js';

interface TopicRow {
  id: string;
  name: string;
  description: string | null;
  partition_count: number;
  replication_factor: number;
  retention_days: number;
  max_message_bytes: number;
  retry_max_attempts: number;
  retry_base_backoff_ms: number;
  retry_max_backoff_ms: number;
  cleanup_policy: string;
  is_active: boolean;
  created_at: Date;
  updated_at: Date;
}

interface PartitionRow {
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

function mapTopicRow(row: TopicRow): Topic {
  return {
    id: row.id,
    name: row.name,
    description: row.description,
    partitionCount: row.partition_count,
    replicationFactor: row.replication_factor,
    retentionDays: row.retention_days,
    maxMessageBytes: row.max_message_bytes,
    retryMaxAttempts: row.retry_max_attempts,
    retryBaseBackoffMs: row.retry_base_backoff_ms,
    retryMaxBackoffMs: row.retry_max_backoff_ms,
    cleanupPolicy: row.cleanup_policy,
    isActive: row.is_active,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function mapPartitionRow(row: PartitionRow): Partition {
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

function getClient(pool: pg.Pool, client?: unknown): pg.Pool | pg.PoolClient {
  return (client as pg.PoolClient | undefined) ?? pool;
}

export class TopicRepository implements TopicRepositoryPort {
  constructor(private readonly pool: pg.Pool) {}

  async create(
    input: CreateTopicInput,
    client?: unknown,
  ): Promise<{ topic: Topic; partitions: Partition[] }> {
    const db = getClient(this.pool, client);

    const topicResult = await db.query<TopicRow>(
      `
        INSERT INTO topics (
          name, description, partition_count, replication_factor,
          retention_days, max_message_bytes, retry_max_attempts,
          retry_base_backoff_ms, retry_max_backoff_ms, cleanup_policy
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        RETURNING *
      `,
      [
        input.name,
        input.description ?? null,
        input.partitionCount,
        input.replicationFactor ?? 1,
        input.retentionDays ?? 7,
        input.maxMessageBytes ?? 1_048_576,
        input.retryMaxAttempts ?? 5,
        input.retryBaseBackoffMs ?? 1000,
        input.retryMaxBackoffMs ?? 300_000,
        input.cleanupPolicy ?? 'delete',
      ],
    );

    const topic = mapTopicRow(topicResult.rows[0]!);
    const partitions: Partition[] = [];

    for (let i = 0; i < input.partitionCount; i++) {
      const partitionResult = await db.query<PartitionRow>(
        `
          INSERT INTO partitions (topic_id, partition_index)
          VALUES ($1, $2)
          RETURNING *
        `,
        [topic.id, i],
      );
      partitions.push(mapPartitionRow(partitionResult.rows[0]!));
    }

    return { topic, partitions };
  }

  async findByName(name: string, client?: unknown): Promise<Topic | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<TopicRow>('SELECT * FROM topics WHERE name = $1', [name]);
    return result.rows[0] ? mapTopicRow(result.rows[0]) : null;
  }

  async findById(id: string, client?: unknown): Promise<Topic | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<TopicRow>('SELECT * FROM topics WHERE id = $1', [id]);
    return result.rows[0] ? mapTopicRow(result.rows[0]) : null;
  }

  async existsByName(name: string, client?: unknown): Promise<boolean> {
    const db = getClient(this.pool, client);
    const result = await db.query('SELECT 1 FROM topics WHERE name = $1', [name]);
    return result.rows.length > 0;
  }

  async list(options: ListTopicsOptions, client?: unknown): Promise<ListTopicsResult> {
    const db = getClient(this.pool, client);
    const conditions: string[] = [];
    const params: unknown[] = [];

    if (options.isActive !== undefined) {
      params.push(options.isActive);
      conditions.push(`is_active = $${params.length}`);
    }

    if (options.namePrefix) {
      params.push(`${options.namePrefix}%`);
      conditions.push(`name LIKE $${params.length}`);
    }

    if (options.cursor) {
      params.push(options.cursor);
      conditions.push(`name > $${params.length}`);
    }

    const whereClause = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';

    const countResult = await db.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM topics ${whereClause}`,
      params,
    );

    params.push(options.limit + 1);
    const listResult = await db.query<TopicRow>(
      `
        SELECT * FROM topics
        ${whereClause}
        ORDER BY name ASC
        LIMIT $${params.length}
      `,
      params,
    );

    const hasMore = listResult.rows.length > options.limit;
    const rows = hasMore ? listResult.rows.slice(0, options.limit) : listResult.rows;
    const topics = rows.map(mapTopicRow);
    const nextCursor = hasMore ? topics[topics.length - 1]?.name ?? null : null;

    return {
      topics,
      nextCursor,
      hasMore,
      totalCount: Number(countResult.rows[0]?.count ?? 0),
    };
  }
}

export class PartitionRepository {
  constructor(private readonly pool: pg.Pool) {}

  async findByTopicId(topicId: string, client?: unknown): Promise<Partition[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<PartitionRow>(
      'SELECT * FROM partitions WHERE topic_id = $1 ORDER BY partition_index ASC',
      [topicId],
    );
    return result.rows.map(mapPartitionRow);
  }

  async findByTopicAndIndex(
    topicId: string,
    partitionIndex: number,
    client?: unknown,
  ): Promise<Partition | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<PartitionRow>(
      'SELECT * FROM partitions WHERE topic_id = $1 AND partition_index = $2',
      [topicId, partitionIndex],
    );
    return result.rows[0] ? mapPartitionRow(result.rows[0]) : null;
  }

  async lockAndIncrementOffset(partitionId: string, client: unknown): Promise<bigint> {
    const db = client as pg.PoolClient;
    const result = await db.query<{ log_end_offset: string }>(
      `
        UPDATE partitions
        SET log_end_offset = log_end_offset + 1,
            message_count = message_count + 1,
            updated_at = NOW()
        WHERE id = $1
        RETURNING log_end_offset - 1 AS log_end_offset
      `,
      [partitionId],
    );

    if (!result.rows[0]) {
      throw new Error(`Partition not found: ${partitionId}`);
    }

    return BigInt(result.rows[0].log_end_offset);
  }
}
