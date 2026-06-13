import { createHash } from 'node:crypto';
import { ErrorCode, NotFoundError, UnprocessableError } from '@streamforge/core';
import type { Partition } from '@streamforge/core';
import type { PartitionRepository } from '@streamforge/database';

export class PartitionRouterService {
  constructor(private readonly partitionRepository: PartitionRepository) {}

  async resolvePartition(
    topicId: string,
    partitionCount: number,
    key: string | null | undefined,
    explicitPartition: number | null | undefined,
  ): Promise<Partition> {
    let partitionIndex: number;

    if (explicitPartition !== null && explicitPartition !== undefined) {
      if (explicitPartition < 0 || explicitPartition >= partitionCount) {
        throw new UnprocessableError(
          ErrorCode.INVALID_PARTITION,
          `Partition ${explicitPartition} is out of range [0, ${partitionCount - 1}]`,
        );
      }
      partitionIndex = explicitPartition;
    } else if (key) {
      partitionIndex = hashKeyToPartition(key, partitionCount);
    } else {
      partitionIndex = 0;
    }

    const partition = await this.partitionRepository.findByTopicAndIndex(
      topicId,
      partitionIndex,
    );

    if (!partition) {
      throw new NotFoundError(ErrorCode.TOPIC_NOT_FOUND, 'Partition not found for topic');
    }

    return partition;
  }
}

export function hashKeyToPartition(key: string, partitionCount: number): number {
  const hash = createHash('sha256').update(key).digest();
  const hashInt = hash.readUInt32BE(0);
  return hashInt % partitionCount;
}

export function computePayloadSize(payload: Record<string, unknown>): number {
  return Buffer.byteLength(JSON.stringify(payload), 'utf8');
}

export function computeChecksum(payload: Record<string, unknown>): string {
  return createHash('sha256').update(JSON.stringify(payload)).digest('hex');
}
