import type { Partition, Topic } from '@streamforge/core';
import type pg from 'pg';
import { getClient } from '../client/db-client.js';
import { wrapPgError } from '../errors/database.errors.js';
import { normalizeLimit, paginateRows } from '../utils/pagination.js';
import type {
  CreateTopicInput,
  ListTopicsOptions,
  ListTopicsResult,
  TopicRepositoryPort,
} from '../ports/repository.ports.js';
import { mapPartitionRow, type PartitionRow } from './partition.repository.js';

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

export class TopicRepository implements TopicRepositoryPort {
  constructor(private readonly pool: pg.Pool) {}

  async create(
    input: CreateTopicInput,
    client?: unknown,
  ): Promise<{ topic: Topic; partitions: Partition[] }> {
    const db = getClient(this.pool, client);

    try {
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

      for (let index = 0; index < input.partitionCount; index++) {
        const partitionResult = await db.query<PartitionRow>(
          `
            INSERT INTO partitions (topic_id, partition_index)
            VALUES ($1, $2)
            RETURNING *
          `,
          [topic.id, index],
        );
        partitions.push(mapPartitionRow(partitionResult.rows[0]!));
      }

      return { topic, partitions };
    } catch (error) {
      throw wrapPgError(error, `Failed to create topic '${input.name}'`);
    }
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
    const result = await db.query('SELECT 1 FROM topics WHERE name = $1 LIMIT 1', [name]);
    return result.rows.length > 0;
  }

  async list(options: ListTopicsOptions, client?: unknown): Promise<ListTopicsResult> {
    const db = getClient(this.pool, client);
    const limit = normalizeLimit(options.limit, 200);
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

    const listParams = [...params, limit + 1];
    const listResult = await db.query<TopicRow>(
      `
        SELECT * FROM topics
        ${whereClause}
        ORDER BY name ASC
        LIMIT $${listParams.length}
      `,
      listParams,
    );

    const paginated = paginateRows(listResult.rows.map(mapTopicRow), limit, (topic) => topic.name);

    return {
      topics: paginated.items,
      nextCursor: paginated.nextCursor,
      hasMore: paginated.hasMore,
      totalCount: Number(countResult.rows[0]?.count ?? 0),
    };
  }
}
