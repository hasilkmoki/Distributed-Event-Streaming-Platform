import type pg from 'pg';
import type {
  ListRetryRecordsOptions,
  RetryRecord,
  RetryRecordStatus,
  RetryRepositoryPort,
  UpsertRetryRecordInput,
} from '../ports/retry.ports.js';

interface RetryRow {
  id: string;
  consumer_group_id: string;
  topic_id: string;
  partition_id: string;
  message_id: string;
  message_offset: string;
  member_id: string;
  retry_count: number;
  max_retries: number;
  failure_reason: string;
  last_failure_at: Date;
  next_retry_at: Date | null;
  status: RetryRecordStatus;
  original_payload: Record<string, unknown>;
  message_key: string | null;
  headers: Record<string, unknown>;
  content_type: string;
  correlation_id: string | null;
  created_at: Date;
  updated_at: Date;
  topic_name?: string;
  partition_index?: number;
}

function getClient(pool: pg.Pool, client?: unknown): pg.Pool | pg.PoolClient {
  return (client as pg.PoolClient | undefined) ?? pool;
}

function mapRetryRow(row: RetryRow): RetryRecord {
  return {
    id: row.id,
    consumerGroupId: row.consumer_group_id,
    topicId: row.topic_id,
    partitionId: row.partition_id,
    messageId: BigInt(row.message_id),
    messageOffset: BigInt(row.message_offset),
    memberId: row.member_id,
    retryCount: row.retry_count,
    maxRetries: row.max_retries,
    failureReason: row.failure_reason,
    lastFailureAt: row.last_failure_at,
    nextRetryAt: row.next_retry_at,
    status: row.status,
    originalPayload: row.original_payload,
    messageKey: row.message_key,
    headers: row.headers ?? {},
    contentType: row.content_type,
    correlationId: row.correlation_id,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    topicName: row.topic_name,
    partitionIndex: row.partition_index,
  };
}

export class RetryRepository implements RetryRepositoryPort {
  constructor(private readonly pool: pg.Pool) {}

  async upsertRetryRecord(input: UpsertRetryRecordInput, client?: unknown): Promise<RetryRecord> {
    const db = getClient(this.pool, client);
    const result = await db.query<RetryRow>(
      `
        INSERT INTO message_retry_records (
          consumer_group_id, topic_id, partition_id, message_id, message_offset,
          member_id, retry_count, max_retries, failure_reason, last_failure_at,
          next_retry_at, status, original_payload, message_key, headers,
          content_type, correlation_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW(), $10, $11, $12, $13, $14, $15, $16)
        ON CONFLICT (consumer_group_id, partition_id, message_offset)
        DO UPDATE SET
          retry_count = EXCLUDED.retry_count,
          member_id = EXCLUDED.member_id,
          failure_reason = EXCLUDED.failure_reason,
          last_failure_at = NOW(),
          next_retry_at = EXCLUDED.next_retry_at,
          status = EXCLUDED.status,
          max_retries = EXCLUDED.max_retries,
          updated_at = NOW()
        RETURNING *
      `,
      [
        input.consumerGroupId,
        input.topicId,
        input.partitionId,
        input.messageId.toString(),
        input.messageOffset.toString(),
        input.memberId,
        input.retryCount,
        input.maxRetries,
        input.failureReason,
        input.nextRetryAt,
        input.status,
        JSON.stringify(input.originalPayload),
        input.messageKey,
        JSON.stringify(input.headers),
        input.contentType,
        input.correlationId,
      ],
    );

    return mapRetryRow(result.rows[0]!);
  }

  async findRetryByGroupPartitionOffset(
    consumerGroupId: string,
    partitionId: string,
    messageOffset: bigint,
    client?: unknown,
  ): Promise<RetryRecord | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<RetryRow>(
      `
        SELECT r.*, t.name AS topic_name, p.partition_index
        FROM message_retry_records r
        JOIN topics t ON t.id = r.topic_id
        JOIN partitions p ON p.id = r.partition_id
        WHERE r.consumer_group_id = $1 AND r.partition_id = $2 AND r.message_offset = $3
      `,
      [consumerGroupId, partitionId, messageOffset.toString()],
    );
    return result.rows[0] ? mapRetryRow(result.rows[0]) : null;
  }

  async listRetryRecords(options: ListRetryRecordsOptions, client?: unknown): Promise<RetryRecord[]> {
    const db = getClient(this.pool, client);
    const params: unknown[] = [options.consumerGroupId];
    const filters: string[] = ['r.consumer_group_id = $1'];

    if (options.memberId) {
      params.push(options.memberId);
      filters.push(`r.member_id = $${params.length}`);
    }

    if (options.topicId) {
      params.push(options.topicId);
      filters.push(`r.topic_id = $${params.length}`);
    }

    if (options.status && options.status.length > 0) {
      params.push(options.status);
      filters.push(`r.status = ANY($${params.length})`);
    } else {
      filters.push(`r.status IN ('pending', 'scheduled')`);
    }

    params.push(Math.min(options.limit ?? 100, 500));

    const result = await db.query<RetryRow>(
      `
        SELECT r.*, t.name AS topic_name, p.partition_index
        FROM message_retry_records r
        JOIN topics t ON t.id = r.topic_id
        JOIN partitions p ON p.id = r.partition_id
        WHERE ${filters.join(' AND ')}
        ORDER BY r.next_retry_at ASC NULLS LAST, r.last_failure_at DESC
        LIMIT $${params.length}
      `,
      params,
    );

    return result.rows.map(mapRetryRow);
  }

  async markMovedToDlq(retryRecordId: string, client?: unknown): Promise<void> {
    const db = getClient(this.pool, client);
    await db.query(
      `
        UPDATE message_retry_records
        SET status = 'moved_to_dlq', next_retry_at = NULL, updated_at = NOW()
        WHERE id = $1
      `,
      [retryRecordId],
    );
  }

  async countPendingRetries(consumerGroupId: string, client?: unknown): Promise<number> {
    const db = getClient(this.pool, client);
    const result = await db.query<{ count: string }>(
      `
        SELECT COUNT(*)::text AS count
        FROM message_retry_records
        WHERE consumer_group_id = $1 AND status IN ('pending', 'scheduled')
      `,
      [consumerGroupId],
    );
    return Number(result.rows[0]?.count ?? 0);
  }
}
