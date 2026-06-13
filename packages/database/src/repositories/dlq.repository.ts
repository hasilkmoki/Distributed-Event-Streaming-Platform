import type pg from 'pg';
import type {
  DlqRepositoryPort,
  DeadLetterMessage,
  DlqMessageStatus,
  InsertDlqMessageInput,
  ListDlqMessagesOptions,
} from '../ports/retry.ports.js';

interface DlqRow {
  id: string;
  consumer_group_id: string;
  topic_id: string;
  partition_id: string;
  original_message_id: string;
  original_offset: string;
  original_payload: Record<string, unknown>;
  message_key: string | null;
  headers: Record<string, unknown>;
  content_type: string;
  correlation_id: string | null;
  failure_reason: string;
  retry_count: number;
  last_failure_at: Date;
  moved_to_dlq_at: Date;
  reprocessed_at: Date | null;
  reprocess_count: number;
  reprocessed_message_id: string | null;
  reprocessed_offset: string | null;
  status: DlqMessageStatus;
  deleted_at: Date | null;
  created_at: Date;
  updated_at: Date;
  topic_name?: string;
  partition_index?: number;
  group_slug?: string;
}

function getClient(pool: pg.Pool, client?: unknown): pg.Pool | pg.PoolClient {
  return (client as pg.PoolClient | undefined) ?? pool;
}

function mapDlqRow(row: DlqRow): DeadLetterMessage {
  return {
    id: row.id,
    consumerGroupId: row.consumer_group_id,
    topicId: row.topic_id,
    partitionId: row.partition_id,
    originalMessageId: BigInt(row.original_message_id),
    originalOffset: BigInt(row.original_offset),
    originalPayload: row.original_payload,
    messageKey: row.message_key,
    headers: row.headers ?? {},
    contentType: row.content_type,
    correlationId: row.correlation_id,
    failureReason: row.failure_reason,
    retryCount: row.retry_count,
    lastFailureAt: row.last_failure_at,
    movedToDlqAt: row.moved_to_dlq_at,
    reprocessedAt: row.reprocessed_at,
    reprocessCount: row.reprocess_count,
    reprocessedMessageId: row.reprocessed_message_id ? BigInt(row.reprocessed_message_id) : null,
    reprocessedOffset: row.reprocessed_offset ? BigInt(row.reprocessed_offset) : null,
    status: row.status,
    deletedAt: row.deleted_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    topicName: row.topic_name,
    partitionIndex: row.partition_index,
    groupSlug: row.group_slug,
  };
}

export class DlqRepository implements DlqRepositoryPort {
  constructor(private readonly pool: pg.Pool) {}

  async insertDlqMessage(input: InsertDlqMessageInput, client?: unknown): Promise<DeadLetterMessage> {
    const db = getClient(this.pool, client);
    const result = await db.query<DlqRow>(
      `
        INSERT INTO dead_letter_messages (
          consumer_group_id, topic_id, partition_id,
          original_message_id, original_offset, original_payload,
          message_key, headers, content_type, correlation_id,
          failure_reason, retry_count, last_failure_at, status
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 'pending')
        RETURNING *
      `,
      [
        input.consumerGroupId,
        input.topicId,
        input.partitionId,
        input.originalMessageId.toString(),
        input.originalOffset.toString(),
        JSON.stringify(input.originalPayload),
        input.messageKey,
        JSON.stringify(input.headers),
        input.contentType,
        input.correlationId,
        input.failureReason,
        input.retryCount,
        input.lastFailureAt,
      ],
    );

    return mapDlqRow(result.rows[0]!);
  }

  async findById(id: string, client?: unknown): Promise<DeadLetterMessage | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<DlqRow>(
      `
        SELECT d.*, t.name AS topic_name, p.partition_index, cg.group_id AS group_slug
        FROM dead_letter_messages d
        JOIN topics t ON t.id = d.topic_id
        JOIN partitions p ON p.id = d.partition_id
        JOIN consumer_groups cg ON cg.id = d.consumer_group_id
        WHERE d.id = $1 AND d.deleted_at IS NULL
      `,
      [id],
    );
    return result.rows[0] ? mapDlqRow(result.rows[0]) : null;
  }

  async listDlqMessages(
    options: ListDlqMessagesOptions,
    client?: unknown,
  ): Promise<{ messages: DeadLetterMessage[]; nextCursor: string | null; hasMore: boolean }> {
    const db = getClient(this.pool, client);
    const limit = Math.min(options.limit ?? 50, 200);
    const params: unknown[] = [];
    const filters: string[] = ['d.deleted_at IS NULL'];

    if (options.consumerGroupId) {
      params.push(options.consumerGroupId);
      filters.push(`d.consumer_group_id = $${params.length}`);
    }

    if (options.topicId) {
      params.push(options.topicId);
      filters.push(`d.topic_id = $${params.length}`);
    }

    if (options.status && options.status.length > 0) {
      params.push(options.status);
      filters.push(`d.status = ANY($${params.length})`);
    }

    if (options.cursor) {
      params.push(options.cursor);
      filters.push(`d.moved_to_dlq_at < (SELECT moved_to_dlq_at FROM dead_letter_messages WHERE id = $${params.length})`);
    }

    params.push(limit + 1);
    const limitParam = `$${params.length}`;

    const result = await db.query<DlqRow>(
      `
        SELECT d.*, t.name AS topic_name, p.partition_index, cg.group_id AS group_slug
        FROM dead_letter_messages d
        JOIN topics t ON t.id = d.topic_id
        JOIN partitions p ON p.id = d.partition_id
        JOIN consumer_groups cg ON cg.id = d.consumer_group_id
        WHERE ${filters.join(' AND ')}
        ORDER BY d.moved_to_dlq_at DESC
        LIMIT ${limitParam}
      `,
      params,
    );

    const hasMore = result.rows.length > limit;
    const rows = hasMore ? result.rows.slice(0, limit) : result.rows;
    const messages = rows.map(mapDlqRow);
    const nextCursor = hasMore && messages.length > 0 ? messages[messages.length - 1]!.id : null;

    return { messages, nextCursor, hasMore };
  }

  async markReprocessed(
    id: string,
    reprocessedMessageId: bigint,
    reprocessedOffset: bigint,
    client?: unknown,
  ): Promise<DeadLetterMessage> {
    const db = getClient(this.pool, client);
    const result = await db.query<DlqRow>(
      `
        UPDATE dead_letter_messages
        SET
          status = 'reprocessed',
          reprocessed_at = NOW(),
          reprocess_count = reprocess_count + 1,
          reprocessed_message_id = $2,
          reprocessed_offset = $3,
          updated_at = NOW()
        WHERE id = $1 AND deleted_at IS NULL AND status = 'pending'
        RETURNING *
      `,
      [id, reprocessedMessageId.toString(), reprocessedOffset.toString()],
    );

    if (!result.rows[0]) {
      throw new Error('DLQ message not found or not eligible for reprocess');
    }

    return mapDlqRow(result.rows[0]);
  }

  async softDelete(id: string, client?: unknown): Promise<DeadLetterMessage> {
    const db = getClient(this.pool, client);
    const result = await db.query<DlqRow>(
      `
        UPDATE dead_letter_messages
        SET status = 'deleted', deleted_at = NOW(), updated_at = NOW()
        WHERE id = $1 AND deleted_at IS NULL
        RETURNING *
      `,
      [id],
    );

    if (!result.rows[0]) {
      throw new Error('DLQ message not found');
    }

    return mapDlqRow(result.rows[0]);
  }
}
