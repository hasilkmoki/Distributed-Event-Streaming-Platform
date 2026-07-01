#!/usr/bin/env tsx
/**
 * Benchmark publish throughput against StreamForge API.
 *
 * Usage:
 *   tsx scripts/benchmark-publish.ts --topic orders.created --count 1000 --concurrency 10
 */

import {
  ensureTopic,
  formatConnectionError,
  getApiUrl,
  getArg,
  getPositiveIntArg,
} from './lib/cli.js';

const API_URL = getApiUrl();
const topic = getArg('--topic', 'benchmark.events');
const count = getPositiveIntArg('--count', '1000');
const concurrency = getPositiveIntArg('--concurrency', '10');

interface BenchmarkResult {
  total: number;
  succeeded: number;
  failed: number;
  durationMs: number;
  messagesPerSecond: number;
}

async function publishMessage(index: number): Promise<boolean> {
  const response = await fetch(`${API_URL}/api/v1/publish`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      topic,
      key: `bench-${index}`,
      payload: {
        index,
        benchmark: true,
        timestamp: new Date().toISOString(),
      },
    }),
  });

  return response.ok;
}

async function runBenchmark(): Promise<BenchmarkResult> {
  await ensureTopic(API_URL, topic);

  let succeeded = 0;
  let failed = 0;
  let nextIndex = 0;
  const startedAt = Date.now();

  async function worker(): Promise<void> {
    while (true) {
      const index = nextIndex;
      nextIndex += 1;
      if (index >= count) return;

      const ok = await publishMessage(index);
      if (ok) succeeded += 1;
      else failed += 1;
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));

  const durationMs = Date.now() - startedAt;
  return {
    total: count,
    succeeded,
    failed,
    durationMs,
    messagesPerSecond: durationMs > 0 ? (succeeded / durationMs) * 1000 : 0,
  };
}

runBenchmark()
  .then((result) => {
    console.log(JSON.stringify(result, null, 2));
    process.exit(result.failed > 0 ? 1 : 0);
  })
  .catch((error) => {
    console.error('Benchmark failed:', formatConnectionError(error, API_URL));
    process.exit(1);
  });
