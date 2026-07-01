# Sequence Diagrams

This document describes critical interaction flows in StreamForge. Diagrams use [Mermaid](https://mermaid.js.org/) syntax and render on GitHub.

---

## 1. Message Publish Flow

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer Client
    participant API as Express API
    participant PS as ProducerService
    participant PR as PartitionRouter
    participant MPR as MessagePersistenceRepository
    participant PG as PostgreSQL
    participant R as Redis
    participant WS as WebSocket Hub

    P->>API: POST /api/v1/publish
    API->>PS: publish(input)
    PS->>PR: resolvePartition(topic, key)
    PR-->>PS: partitionIndex
    PS->>MPR: appendMessageAtomic(tx)
    MPR->>PG: BEGIN; lock partition; INSERT message; UPDATE offset
    PG-->>MPR: messageId, offset
    MPR-->>PS: AppendResult
    PS->>R: PUBLISH message.published
    PS->>R: INCR metrics (publish latency, throughput)
    R-->>WS: pub/sub event
    WS-->>P: live:event (MessagePublished) [via dashboard]
    PS-->>API: PublishResult
    API-->>P: 200 { data: { offset, partition_index } }
```

---

## 2. Consumer Poll & Acknowledge Flow

```mermaid
sequenceDiagram
    autonumber
    participant C as Consumer Client
    participant API as Express API
    participant CS as ConsumerService
    participant AC as AssignmentCache (Redis)
    participant MR as MessageReadRepository
    participant PG as PostgreSQL
    participant AS as AcknowledgementService
    participant OS as OffsetService

    C->>API: GET /api/v1/consume?group_id&member_id
    API->>CS: consumeMessages(query)
    CS->>AC: getAssignments(member)
    AC-->>CS: partitionIds[]
    CS->>MR: fetchFromPartitions(offsets)
    MR->>PG: SELECT messages WHERE offset > committed
    PG-->>MR: rows[]
    MR-->>CS: records[]
    CS->>CS: recordConsumeLatency()
    CS-->>API: ConsumeResult
    API-->>C: 200 { data: { messages[] } }

    Note over C,OS: After processing

    C->>API: POST /api/v1/ack
    API->>AS: acknowledge(offsets)
    AS->>OS: commitOffsets(tx)
    OS->>PG: UPSERT committed_offsets
    OS->>PG: INSERT offset_commit_history
    OS->>Redis: cache + pub/sub offset.committed
    OS-->>API: AckResult
    API-->>C: 200 { data: { committed_offsets[] } }
```

---

## 3. Consumer Group Join & Rebalance

```mermaid
sequenceDiagram
    autonumber
    participant M as New Member
    participant API as Express API
    participant CGS as ConsumerGroupService
    participant PAS as PartitionAssignmentService
    participant PG as PostgreSQL
    participant R as Redis

    M->>API: POST /api/v1/groups/join
    API->>CGS: joinGroup(input)
    CGS->>PG: INSERT/UPDATE member (status=active)
    CGS->>PAS: rebalance(groupId, reason=join)
    PAS->>PG: new generation_id
    PAS->>PG: DELETE old partition_assignments
    PAS->>PG: INSERT round-robin assignments
    PAS->>PG: COMMIT
    PAS->>R: invalidate assignment cache
    PAS-->>CGS: RebalanceResult
    CGS-->>API: JoinResult
    API-->>M: 200 { assignments[], generation_id }
```

---

## 4. Retry & Dead Letter Queue Flow

```mermaid
sequenceDiagram
    autonumber
    participant C as Consumer
    participant API as Express API
    participant RS as RetryService
    participant PG as PostgreSQL
    participant DS as DlqService

    C->>API: POST /api/v1/retry
    API->>RS: scheduleRetry(failure)
    RS->>PG: UPSERT message_retry_records
    alt retry_count < max_retries
        RS->>PG: status=scheduled, next_retry_at=backoff
        RS-->>API: RetryScheduled
    else retries exhausted
        RS->>PG: INSERT dead_letter_messages
        RS->>PG: status=moved_to_dlq
        RS-->>API: MovedToDlq
    end
    API-->>C: 200

    Note over C,DS: Operator reprocesses DLQ message

    C->>API: POST /api/v1/dlq/reprocess
    API->>DS: reprocessMessage(dlqId)
    DS->>PG: load DLQ record
    DS->>ProducerService: publish(original payload)
    DS->>PG: UPDATE dlq status=reprocessed
    API-->>C: 200
```

---

## 5. Monitoring & Real-Time Dashboard

```mermaid
sequenceDiagram
    autonumber
    participant D as React Dashboard
    participant WS as Socket.io Hub
    participant MS as MonitoringService
    participant PG as PostgreSQL
    participant R as Redis

    D->>WS: connect /socket.io
    WS-->>D: connected

    loop every METRICS_BROADCAST_INTERVAL_MS
        WS->>MS: refreshMetricsCache()
        MS->>PG: platform counts, lag queries
        MS->>R: latency samples, throughput
        MS-->>WS: PlatformMetricsSnapshot
        WS-->>D: live:event (MetricsUpdate)
    end

    Note over R,WS: On publish or offset commit

    R-->>WS: pub/sub message.published
    WS-->>D: live:event (MessagePublished)
```

---

## 6. Graceful Shutdown

```mermaid
sequenceDiagram
    autonumber
    participant OS as Process (SIGTERM)
    participant Main as main.ts
    participant HTTP as HTTP Server
    participant WS as WebSocketHub
    participant Redis as RedisConnectionManager
    participant PG as DatabaseConnectionManager

    OS->>Main: SIGTERM / SIGINT
    Main->>HTTP: server.close()
    Main->>WS: shutdown()
    WS-->>Main: io closed
    Main->>Redis: shutdown()
    Main->>PG: shutdown()
    Main->>OS: process.exit(0)
```
