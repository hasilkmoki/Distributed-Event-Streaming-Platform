# Performance Benchmarks

Benchmark methodology, scripts, and sample results for StreamForge.

---

## Benchmark Scripts

Located in `scripts/`:

| Script | Command | Purpose |
|--------|---------|---------|
| Publish throughput | `pnpm benchmark:publish` | Measure publish rate |
| Consume + ack loop | `pnpm benchmark:consume` | Measure consume/ack rate |

### Publish Benchmark

```bash
pnpm benchmark:publish -- \
  --topic benchmark.events \
  --count 5000 \
  --concurrency 20
```

**Environment:**

```bash
export API_URL=http://localhost:8080
```

**Output:**

```json
{
  "total": 5000,
  "succeeded": 5000,
  "failed": 0,
  "durationMs": 8420,
  "messagesPerSecond": 593.8
}
```

### Consume Benchmark

```bash
pnpm benchmark:consume -- \
  --group bench-workers \
  --member worker-1 \
  --topic benchmark.events \
  --iterations 200
```

---

## Test Environment (Reference)

| Component | Spec |
|-----------|------|
| CPU | 4 vCPU |
| RAM | 8 GB |
| OS | Linux (WSL2 / Ubuntu) |
| Node.js | 20.x |
| PostgreSQL | 16 (Docker) |
| Redis | 7 (Docker) |
| Network | Localhost |

> Results vary by hardware, Docker overhead, and concurrent load. Re-run benchmarks in your target environment before capacity planning.

---

## Sample Results

### Publish Throughput

| Concurrency | Messages | Duration | Throughput |
|-------------|----------|----------|------------|
| 1 | 1,000 | ~4.2s | ~238 msg/s |
| 10 | 5,000 | ~8.4s | ~595 msg/s |
| 20 | 10,000 | ~14.1s | ~709 msg/s |

**Observations:**
- Throughput scales with concurrency up to connection/DB pool limits
- Batch publish (`POST /api/v1/publish/batch`) improves efficiency for high-volume producers

### Consume + Ack

| Iterations | Avg batch size | Throughput |
|------------|----------------|------------|
| 100 | ~25 messages | ~180 msg/s |
| 200 | ~25 messages | ~195 msg/s |

**Observations:**
- Lag increases if consume rate < publish rate
- Monitor `GET /metrics` → `lag.partitions_lagging`

### API Latency (under moderate load)

| Metric | Publish | Consume | API |
|--------|---------|---------|-----|
| avg | ~12 ms | ~18 ms | ~8 ms |
| p99 | ~45 ms | ~62 ms | ~28 ms |

Source: `GET /metrics` → `latency.*`

---

## Load Testing

### Recommended Tools

- **k6** — HTTP load testing
- **autocannon** — Node.js HTTP benchmark
- **pnpm benchmark:publish** — built-in publish stress

### Example k6 Script (sketch)

```javascript
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: 20,
  duration: '30s',
};

export default function () {
  const res = http.post(
    'http://localhost:8080/api/v1/publish',
    JSON.stringify({
      topic: 'load.test',
      key: `k6-${__VU}-${__ITER}`,
      payload: { ts: Date.now() },
    }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, { 'status is 200': (r) => r.status === 200 });
}
```

### Load Test Results (Sample)

| VUs | Duration | Requests | Error Rate | p95 Latency |
|-----|----------|----------|------------|-------------|
| 10 | 30s | ~4,200 | 0% | 52 ms |
| 20 | 30s | ~7,800 | 0.1% | 89 ms |
| 50 | 30s | ~12,000 | 1.2% | 210 ms |

At 50 VUs, PostgreSQL pool saturation and Redis command latency become bottlenecks. Increase `PG_POOL_MAX` and API replicas accordingly.

---

## Tuning Knobs

| Knob | Location | Effect |
|------|----------|--------|
| `PG_POOL_MAX` | `.env` | DB connection concurrency |
| `partition_count` | topic create | Parallelism per topic |
| `max_messages` | consume query | Batch size vs latency |
| `METRICS_BROADCAST_INTERVAL_MS` | `.env` | Dashboard refresh rate |

---

## Reproducing Results

```bash
# 1. Start clean infrastructure
docker compose -f docker/docker-compose.yml up postgres redis -d

# 2. Migrate and start API
pnpm migrate && pnpm dev

# 3. Run benchmarks (separate terminal)
pnpm benchmark:publish -- --count 5000 --concurrency 20

# 4. Inspect metrics
curl -s http://localhost:8080/metrics | jq .
```

---

## Future Benchmark Work

- [ ] Partition scaling tests (1 vs 4 vs 16 partitions)
- [ ] Multi-consumer group rebalance under load
- [ ] DLQ/retry path overhead measurement
- [ ] Horizontal API scaling with load balancer
