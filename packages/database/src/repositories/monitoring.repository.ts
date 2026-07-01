import type pg from 'pg';
import { getClient } from '../client/db-client.js';

export interface PlatformCounts {
  activeTopics: number;
  activeConsumerGroups: number;
  activeConsumers: number;
  messagesPublishedTotal: number;
  retryPending: number;
  dlqPending: number;
  totalLag: bigint;
  partitionsLagging: number;
}

export interface TopicMetricRow {
  topicId: string;
  topicName: string;
  partitionCount: number;
  messageCount: bigint;
  logEndOffset: bigint;
  consumerLag: bigint;
}

export interface ConsumerGroupMetricRow {
  groupId: string;
  groupSlug: string;
  activeMembers: number;
  totalMembers: number;
  assignedPartitions: number;
  totalLag: bigint;
  partitionsLagging: number;
}

export class MonitoringRepository {
  constructor(private readonly pool: pg.Pool) {}

  async getPlatformCounts(client?: unknown): Promise<PlatformCounts> {
    const db = getClient(this.pool, client);

    const result = await db.query<{
      active_topics: string;
      active_groups: string;
      active_consumers: string;
      messages_total: string;
      retry_pending: string;
      dlq_pending: string;
      total_lag: string;
      partitions_lagging: string;
    }>(`
      SELECT
        (SELECT COUNT(*)::text FROM topics WHERE is_active = TRUE) AS active_topics,
        (SELECT COUNT(*)::text FROM consumer_groups WHERE is_active = TRUE) AS active_groups,
        (SELECT COUNT(*)::text FROM consumer_group_members WHERE status = 'active') AS active_consumers,
        (SELECT COALESCE(SUM(message_count), 0)::text FROM partitions) AS messages_total,
        (SELECT COUNT(*)::text FROM message_retry_records WHERE status IN ('pending', 'scheduled')) AS retry_pending,
        (SELECT COUNT(*)::text FROM dead_letter_messages WHERE status = 'pending' AND deleted_at IS NULL) AS dlq_pending,
        (
          SELECT COALESCE(SUM(GREATEST(p.log_end_offset - COALESCE(co.committed_offset, p.oldest_offset), 0)), 0)::text
          FROM partitions p
          LEFT JOIN committed_offsets co ON co.partition_id = p.id
        ) AS total_lag,
        (
          SELECT COUNT(*)::text
          FROM partitions p
          LEFT JOIN committed_offsets co ON co.partition_id = p.id
          WHERE GREATEST(p.log_end_offset - COALESCE(co.committed_offset, p.oldest_offset), 0) > 0
        ) AS partitions_lagging
    `);

    const row = result.rows[0]!;
    return {
      activeTopics: Number(row.active_topics),
      activeConsumerGroups: Number(row.active_groups),
      activeConsumers: Number(row.active_consumers),
      messagesPublishedTotal: Number(row.messages_total),
      retryPending: Number(row.retry_pending),
      dlqPending: Number(row.dlq_pending),
      totalLag: BigInt(row.total_lag),
      partitionsLagging: Number(row.partitions_lagging),
    };
  }

  async getTopicMetrics(client?: unknown): Promise<TopicMetricRow[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<{
      topic_id: string;
      topic_name: string;
      partition_count: string;
      message_count: string;
      log_end_offset: string;
      consumer_lag: string;
    }>(`
      SELECT
        t.id AS topic_id,
        t.name AS topic_name,
        COUNT(p.id)::text AS partition_count,
        COALESCE(SUM(p.message_count), 0)::text AS message_count,
        COALESCE(SUM(p.log_end_offset), 0)::text AS log_end_offset,
        COALESCE(SUM(GREATEST(p.log_end_offset - COALESCE(co.committed_offset, p.oldest_offset), 0)), 0)::text AS consumer_lag
      FROM topics t
      JOIN partitions p ON p.topic_id = t.id
      LEFT JOIN committed_offsets co ON co.partition_id = p.id AND co.topic_id = t.id
      WHERE t.is_active = TRUE
      GROUP BY t.id, t.name
      ORDER BY t.name ASC
    `);

    return result.rows.map((row) => ({
      topicId: row.topic_id,
      topicName: row.topic_name,
      partitionCount: Number(row.partition_count),
      messageCount: BigInt(row.message_count),
      logEndOffset: BigInt(row.log_end_offset),
      consumerLag: BigInt(row.consumer_lag),
    }));
  }

  async getConsumerGroupMetrics(client?: unknown): Promise<ConsumerGroupMetricRow[]> {
    const db = getClient(this.pool, client);
    const result = await db.query<{
      group_id: string;
      group_slug: string;
      active_members: string;
      total_members: string;
      assigned_partitions: string;
      total_lag: string;
      partitions_lagging: string;
    }>(`
      SELECT
        cg.id AS group_id,
        cg.group_id AS group_slug,
        COUNT(DISTINCT CASE WHEN m.status = 'active' THEN m.id END)::text AS active_members,
        COUNT(DISTINCT m.id)::text AS total_members,
        COUNT(DISTINCT pa.partition_id)::text AS assigned_partitions,
        COALESCE(SUM(GREATEST(p.log_end_offset - COALESCE(co.committed_offset, p.oldest_offset), 0)), 0)::text AS total_lag,
        COUNT(DISTINCT CASE
          WHEN GREATEST(p.log_end_offset - COALESCE(co.committed_offset, p.oldest_offset), 0) > 0 THEN p.id
        END)::text AS partitions_lagging
      FROM consumer_groups cg
      LEFT JOIN consumer_group_members m ON m.consumer_group_id = cg.id
      LEFT JOIN partition_assignments pa ON pa.consumer_group_id = cg.id
      LEFT JOIN partitions p ON p.id = pa.partition_id
      LEFT JOIN committed_offsets co ON co.consumer_group_id = cg.id AND co.partition_id = p.id
      WHERE cg.is_active = TRUE
      GROUP BY cg.id, cg.group_id
      ORDER BY cg.group_id ASC
    `);

    return result.rows.map((row) => ({
      groupId: row.group_id,
      groupSlug: row.group_slug,
      activeMembers: Number(row.active_members),
      totalMembers: Number(row.total_members),
      assignedPartitions: Number(row.assigned_partitions),
      totalLag: BigInt(row.total_lag),
      partitionsLagging: Number(row.partitions_lagging),
    }));
  }
}
