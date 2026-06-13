import type pg from 'pg';
import type {
  FetchMessagesInput,
  FetchedMessageRow,
  MessageReadRepositoryPort,
} from '../ports/consumer.ports.js';

interface MessageFetchRow {
  id: string;
  topic_id: string;
  partition_id: string;
  offset: string;
  message_key: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  content_type: string;
  ingested_at: Date;
  event_timestamp: Date | null;
}

function getClient(pool: pg.Pool, client?: unknown): pg.Pool | pg.PoolClient {
  return (client as pg.PoolClient | undefined) ?? pool;
}

export class MessageReadRepository implements MessageReadRepositoryPort {
  constructor(private readonly pool: pg.Pool) {}

  async fetchRange(input: FetchMessagesInput, client?: unknown): Promise<FetchedMessageRow[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<MessageFetchRow>(
      `
        SELECT
          id, topic_id, partition_id, offset, message_key,
          payload, headers, content_type, ingested_at, event_timestamp
        FROM messages
        WHERE partition_id = $1 AND offset >= $2
        ORDER BY offset ASC
        LIMIT $3
      `,
      [input.partitionId, input.fromOffset.toString(), input.maxRecords],
    );

    const rows: FetchedMessageRow[] = [];
    let totalBytes = 0;

    for (const row of result.rows) {
      const payloadSize = Buffer.byteLength(JSON.stringify(row.payload), 'utf8');
      if (rows.length > 0 && totalBytes + payloadSize > input.maxBytes) {
        break;
      }
      totalBytes += payloadSize;
      rows.push({
        id: BigInt(row.id),
        topicId: row.topic_id,
        partitionId: row.partition_id,
        offset: BigInt(row.offset),
        messageKey: row.message_key,
        payload: row.payload,
        headers: row.headers ?? {},
        contentType: row.content_type,
        ingestedAt: row.ingested_at,
        eventTimestamp: row.event_timestamp,
      });
    }

    return rows;
  }

  async findByPartitionOffset(
    partitionId: string,
    offset: bigint,
    client?: unknown,
  ): Promise<FetchedMessageRow | null> {
    const db = getClient(this.pool, client);
    const result = await db.query<MessageFetchRow>(
      `
        SELECT
          id, topic_id, partition_id, offset, message_key,
          payload, headers, content_type, ingested_at, event_timestamp
        FROM messages
        WHERE partition_id = $1 AND offset = $2
      `,
      [partitionId, offset.toString()],
    );

    const row = result.rows[0];
    if (!row) return null;

    return {
      id: BigInt(row.id),
      topicId: row.topic_id,
      partitionId: row.partition_id,
      offset: BigInt(row.offset),
      messageKey: row.message_key,
      payload: row.payload,
      headers: row.headers ?? {},
      contentType: row.content_type,
      ingestedAt: row.ingested_at,
      eventTimestamp: row.event_timestamp,
    };
  }
}
