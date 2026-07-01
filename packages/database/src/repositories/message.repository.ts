import { requireClient } from '../client/db-client.js';
import { wrapPgError } from '../errors/database.errors.js';
import type { AppendMessageInput, AppendMessageResult, MessageRepositoryPort } from '../ports/repository.ports.js';

interface MessageRow {
  id: string;
  ingested_at: Date;
}

export class MessageRepository implements MessageRepositoryPort {
  async append(
    input: AppendMessageInput,
    assignedOffset: bigint,
    client: unknown,
  ): Promise<AppendMessageResult> {
    const db = requireClient(client);

    try {
      const result = await db.query<MessageRow>(
        `
          INSERT INTO messages (
            topic_id, partition_id, "offset", message_key, payload, headers,
            content_type, producer_id, correlation_id, event_timestamp,
            size_bytes, checksum
          )
          VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
          RETURNING id, ingested_at
        `,
        [
          input.topicId,
          input.partitionId,
          assignedOffset.toString(),
          input.messageKey,
          JSON.stringify(input.payload),
          JSON.stringify(input.headers),
          input.contentType,
          input.producerId,
          input.correlationId,
          input.eventTimestamp,
          input.sizeBytes,
          input.checksum,
        ],
      );

      const row = result.rows[0];
      if (!row) {
        throw new Error('Failed to append message');
      }

      return {
        messageId: BigInt(row.id),
        offset: assignedOffset,
        ingestedAt: row.ingested_at,
      };
    } catch (error) {
      throw wrapPgError(
        error,
        `Failed to append message to partition ${input.partitionId} at offset ${assignedOffset}`,
      );
    }
  }
}
