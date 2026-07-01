import type pg from 'pg';
import { requireClient } from '../client/db-client.js';
import { wrapPgError } from '../errors/database.errors.js';
import type {
  AppendMessageInput,
  AppendMessageResult,
  MessageRepositoryPort,
  PartitionRepositoryPort,
} from '../ports/repository.ports.js';

export interface AtomicAppendResult extends AppendMessageResult {
  partitionId: string;
}

/**
 * Facade coordinating atomic message publish:
 * 1. Lock partition row and generate offset
 * 2. Insert message at assigned offset
 *
 * Both steps share the same transaction client — failure rolls back both.
 */
export class MessagePersistenceRepository {
  constructor(
    private readonly partitionRepository: PartitionRepositoryPort,
    private readonly messageRepository: MessageRepositoryPort,
  ) {}

  async appendAtomic(input: AppendMessageInput, client: pg.PoolClient): Promise<AtomicAppendResult> {
    requireClient(client);

    try {
      const assignedOffset = await this.partitionRepository.lockAndIncrementOffset(
        input.partitionId,
        client,
      );

      const appendResult = await this.messageRepository.append(input, assignedOffset, client);

      return {
        ...appendResult,
        partitionId: input.partitionId,
      };
    } catch (error) {
      throw wrapPgError(error, 'Atomic message append failed');
    }
  }
}
