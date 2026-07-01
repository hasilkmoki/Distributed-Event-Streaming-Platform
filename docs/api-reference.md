# API Reference

Base URL: `http://localhost:8080`

All versioned domain endpoints are prefixed with `/api/v1`. Monitoring endpoints are also available at the root path for operational tooling compatibility.

## Response Envelope

Successful responses:

```json
{
  "data": { },
  "meta": {
    "request_id": "uuid",
    "timestamp": "2026-06-12T10:00:00.000Z"
  }
}
```

Error responses:

```json
{
  "error": {
    "code": "TOPIC_NOT_FOUND",
    "message": "Topic not found",
    "details": [],
    "request_id": "uuid",
    "timestamp": "2026-06-12T10:00:00.000Z"
  }
}
```

---

## Monitoring APIs

### GET `/metrics`

Platform-wide metrics snapshot.

**Response `data` fields:**

| Field | Type | Description |
|-------|------|-------------|
| `throughput.messages_per_second` | number | Rolling publish rate |
| `throughput.messages_published_total` | number | Cumulative published |
| `throughput.messages_consumed_total` | number | Cumulative consumed |
| `latency.publish_ms` | object | `{ avg, p99, count }` |
| `latency.consume_ms` | object | `{ avg, p99, count }` |
| `latency.api_response_ms` | object | `{ avg, p99, count }` |
| `entities.active_topics` | number | Active topic count |
| `entities.active_consumer_groups` | number | Active group count |
| `entities.active_consumers` | number | Active member count |
| `queues.retry_pending` | number | Pending retry records |
| `queues.dlq_pending` | number | Pending DLQ messages |
| `lag.total_lag` | string | Aggregate consumer lag |
| `lag.partitions_lagging` | number | Partitions with lag > 0 |
| `uptime_seconds` | number | API process uptime |

---

### GET `/health`

Dependency health check.

**Status codes:** `200` (ok/degraded), `503` (down)

```json
{
  "status": "ok",
  "postgres": { "healthy": true, "latencyMs": 2, "pool": { } },
  "redis": { "healthy": true, "latencyMs": 1, "stats": { } },
  "metrics": { },
  "timestamp": "2026-06-12T10:00:00.000Z"
}
```

---

### GET `/system/status`

Operational status for dashboards and alerting.

**Status codes:** `200` (operational/degraded), `503` (down)

---

### GET `/topics/metrics`

Per-topic partition, message, and lag metrics.

**Alias:** `GET /api/v1/topics/metrics`

---

### GET `/consumers/metrics`

Per consumer group membership, assignment, and lag metrics.

**Alias:** `GET /api/v1/consumers/metrics`

---

## Topics

### POST `/api/v1/topics`

Create a topic with partitions.

**Body:**

```json
{
  "name": "orders.created",
  "partition_count": 4,
  "description": "Order creation events",
  "retention_days": 7,
  "max_message_bytes": 1048576
}
```

**Response:** `201` — `TopicResponseDTO`

---

### GET `/api/v1/topics`

List topics with pagination.

**Query:** `limit`, `cursor`, `include_partitions`

---

## Publishing

### POST `/api/v1/publish`

Publish a single message.

**Body:**

```json
{
  "topic": "orders.created",
  "key": "order-123",
  "partition": null,
  "payload": { "order_id": "123", "amount": 99.99 },
  "headers": { "source": "checkout" },
  "correlation_id": "req-abc"
}
```

**Response:** `200` — offset, partition_index, message_id

---

### POST `/api/v1/publish/batch`

Batch publish up to configured limit.

**Body:**

```json
{
  "topic": "orders.created",
  "messages": [
    { "key": "a", "payload": { "id": 1 } },
    { "key": "b", "payload": { "id": 2 } }
  ]
}
```

---

## Consumer Groups

### POST `/api/v1/groups`

Create a consumer group.

```json
{
  "group_id": "fulfillment-workers",
  "assignment_strategy": "round_robin",
  "session_timeout_ms": 30000
}
```

---

### POST `/api/v1/groups/join`

Join group and trigger rebalance.

```json
{
  "group_id": "fulfillment-workers",
  "member_id": "worker-1",
  "topics": ["orders.created"]
}
```

---

### POST `/api/v1/groups/leave`

Leave group and trigger rebalance.

---

### GET `/api/v1/groups/:id/status`

Group status including assignments, members, and lag.

---

## Consumers

### POST `/api/v1/consumers/register`

Register a consumer member session.

### POST `/api/v1/consumers/subscribe`

Subscribe member to topics (triggers rebalance).

### GET `/api/v1/consume`

Poll messages from assigned partitions.

**Query:** `group_id`, `member_id`, `max_messages`, `timeout_ms`

### POST `/api/v1/ack`

Commit processed offsets.

```json
{
  "group_id": "fulfillment-workers",
  "member_id": "worker-1",
  "offsets": [
    { "topic": "orders.created", "partition_index": 0, "offset": 42 }
  ]
}
```

---

## Offsets

### POST `/api/v1/offsets/commit`

Explicit offset commit (admin/advanced).

### POST `/api/v1/offsets/reset`

Reset offsets for recovery.

### GET `/api/v1/offsets/:consumerId`

Read committed offsets and lag.

### GET `/api/v1/offsets/:consumerId/recovery`

Recovery positions after rebalance.

---

## Retry Queue

### POST `/api/v1/retry`

Schedule retry for a failed message.

```json
{
  "group_id": "fulfillment-workers",
  "member_id": "worker-1",
  "topic": "orders.created",
  "partition_index": 0,
  "offset": 10,
  "failure_reason": "downstream timeout"
}
```

### GET `/api/v1/retry/status`

Query retry queue status.

**Query:** `group_id`, `member_id`, `topic`

---

## Dead Letter Queue

### GET `/api/v1/dlq`

List DLQ messages.

**Query:** `group_id`, `topic`, `status`, `limit`, `cursor`

### POST `/api/v1/dlq/reprocess`

Reprocess a DLQ message back to a topic.

### DELETE `/api/v1/dlq/:id`

Soft-delete a DLQ message.

---

## WebSocket (Socket.io)

**Path:** `/socket.io`  
**CORS:** Configured via `CORS_ORIGIN`

**Server → Client events:**

| Event | Payload |
|-------|---------|
| `connected` | `{ timestamp }` |
| `live:event` | `{ type, timestamp, payload }` |

**Event types:** `MessagePublished`, `OffsetCommitted`, `MetricsUpdate`, `HealthUpdate`

---

## Error Codes

| Code | HTTP | Description |
|------|------|-------------|
| `VALIDATION_ERROR` | 400 | Invalid request |
| `TOPIC_NOT_FOUND` | 404 | Unknown topic |
| `GROUP_NOT_FOUND` | 404 | Unknown consumer group |
| `MEMBER_NOT_FOUND` | 404 | Unknown member |
| `PARTITION_NOT_ASSIGNED` | 403 | Member lacks assignment |
| `OFFSET_OUT_OF_RANGE` | 422 | Invalid offset |
| `REBALANCE_IN_PROGRESS` | 409 | Group rebalancing |
| `BROKER_UNAVAILABLE` | 503 | Dependency failure |
| `INTERNAL_ERROR` | 500 | Unexpected server error |
