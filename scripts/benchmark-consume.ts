#!/usr/bin/env tsx
/**
 * Benchmark consume + ack loop for a consumer group member.
 *
 * Usage:
 *   tsx scripts/benchmark-consume.ts --group bench-workers --member worker-1 --topic benchmark.events --iterations 100
 */

import {
  ensureTopic,
  formatConnectionError,
  getApiUrl,
  getArg,
  getPositiveIntArg,
  postJson,
  sleep,
} from './lib/cli.js';

const API_URL = getApiUrl();
const groupId = getArg('--group', 'bench-workers');
const memberId = getArg('--member', 'worker-1');
const topic = getArg('--topic', 'benchmark.events');
const iterations = getPositiveIntArg('--iterations', '100');

interface ConsumeResponse {
  data: {
    records: Array<{
      topic: string;
      partition_index: number;
      offset: string;
    }>;
    next_offsets: Array<{
      topic: string;
      partition_index: number;
      next_offset: string;
    }>;
  };
}

async function setup(): Promise<void> {
  await ensureTopic(API_URL, topic);

  await postJson(API_URL, '/api/v1/groups', {
    group_id: groupId,
    assignment_strategy: 'round_robin',
  }, { ignoreStatuses: [409] });

  await postJson(API_URL, '/api/v1/groups/join', {
    group_id: groupId,
    member_id: memberId,
    topics: [topic],
  });

  await postJson(API_URL, '/api/v1/consumers/register', {
    group_id: groupId,
    member_id: memberId,
    client_id: 'benchmark',
  }, { ignoreStatuses: [409] });

  await postJson(API_URL, '/api/v1/consumers/subscribe', {
    group_id: groupId,
    member_id: memberId,
    topics: [topic],
  });
}

async function run(): Promise<void> {
  await setup();

  let consumed = 0;
  const startedAt = Date.now();

  for (let i = 0; i < iterations; i += 1) {
    const response = await fetch(
      `${API_URL}/api/v1/consume?group_id=${encodeURIComponent(groupId)}&member_id=${encodeURIComponent(memberId)}&max_records=50`,
    );

    if (!response.ok) {
      const body = await response.text();
      throw new Error(`Consume failed (${response.status}): ${body}`);
    }

    const payload = (await response.json()) as ConsumeResponse;
    const records = payload.data.records;

    if (records.length === 0) {
      await sleep(100);
      continue;
    }

    consumed += records.length;

    const offsetsToCommit = payload.data.next_offsets.map((entry) => ({
      topic: entry.topic,
      partition_index: entry.partition_index,
      offset: Number(entry.next_offset),
    }));

    if (offsetsToCommit.length === 0) {
      throw new Error('Consume returned records but no next_offsets to commit');
    }

    await postJson(API_URL, '/api/v1/ack', {
      group_id: groupId,
      member_id: memberId,
      offsets: offsetsToCommit,
    });
  }

  const durationMs = Date.now() - startedAt;
  console.log(
    JSON.stringify(
      {
        group_id: groupId,
        member_id: memberId,
        consumed,
        iterations,
        duration_ms: durationMs,
        messages_per_second: durationMs > 0 ? (consumed / durationMs) * 1000 : 0,
      },
      null,
      2,
    ),
  );
}

run().catch((error) => {
  console.error('Consume benchmark failed:', formatConnectionError(error, API_URL));
  process.exit(1);
});
