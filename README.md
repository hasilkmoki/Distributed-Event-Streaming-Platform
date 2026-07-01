<p align="center">
  <img src="docs/images/architecture.png" alt="StreamForge Architecture" width="720" />
</p>

<h1 align="center">StreamForge</h1>

<p align="center">
  <strong>A production-grade, Kafka-inspired distributed event streaming platform</strong><br/>
  Built with Node.js · TypeScript · PostgreSQL · Redis · React
</p>

<p align="center">
  <a href="#-features">Features</a> •
  <a href="#-quick-start">Quick Start</a> •
  <a href="#-api-documentation">API</a> •
  <a href="#-monitoring-dashboard">Dashboard</a> •
  <a href="docs/deployment.md">Deployment</a> •
  <a href="docs/contributing.md">Contributing</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/node-%3E%3D20-339933?logo=node.js&logoColor=white" alt="Node 20+" />
  <img src="https://img.shields.io/badge/typescript-5.7-3178C6?logo=typescript&logoColor=white" alt="TypeScript" />
  <img src="https://img.shields.io/badge/postgresql-16-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL 16" />
  <img src="https://img.shields.io/badge/redis-7-DC382D?logo=redis&logoColor=white" alt="Redis 7" />
  <img src="https://img.shields.io/badge/license-MIT-green" alt="MIT License" />
</p>

---

## Table of Contents

- [Project Overview](#-project-overview)
- [Motivation & Problem Statement](#-motivation--problem-statement)
- [Features](#-features)
- [System Architecture](#-system-architecture)
- [High-Level Design (HLD)](#-high-level-design-hld)
- [Low-Level Design (LLD)](#-low-level-design-lld)
- [Technology Stack](#-technology-stack)
- [Folder Structure](#-folder-structure)
- [Database Schema](#-database-schema)
- [API Documentation](#-api-documentation)
- [Sequence Diagrams](#-sequence-diagrams)
- [Event Flow Diagrams](#-event-flow-diagrams)
- [Message Lifecycle](#-message-lifecycle)
- [Installation Guide](#-installation-guide)
- [Sample API Requests](#-sample-api-requests)
- [Screenshots](#-screenshots)
- [Performance Benchmarks](#-performance-benchmarks)
- [Monitoring Dashboard](#-monitoring-dashboard)
- [Security Considerations](#-security-considerations)
- [Scalability Considerations](#-scalability-considerations)
- [Design Decisions](#-design-decisions)
- [Trade-offs](#-trade-offs)
- [Future Improvements](#-future-improvements)
- [Common Errors & Troubleshooting](#-common-errors--troubleshooting)
- [Testing Guide](#-testing-guide)
- [Contributing](#-contributing)
- [License](#-license)

---

## 📌 Project Overview

**StreamForge** is an open-source, distributed event streaming platform that provides durable message storage, partitioned topics, consumer groups with automatic rebalancing, offset tracking, retry queues, dead letter queues, and real-time operational monitoring.

It is designed as a **learning and production-starter** implementation of core streaming primitives found in systems like Apache Kafka — implemented with a pragmatic, operationally friendly stack (PostgreSQL + Redis + Node.js) rather than a custom distributed log protocol.

| Attribute | Detail |
|-----------|--------|
| **Project type** | Event streaming platform / message broker |
| **Primary language** | TypeScript |
| **Persistence** | PostgreSQL (source of truth) |
| **Cache & fan-out** | Redis (sessions, assignments, metrics, pub/sub) |
| **API style** | REST (`/api/v1`) + operational endpoints + Socket.io |
| **UI** | React dashboard with live metrics |

---

## 🎯 Motivation & Problem Statement

Modern applications are increasingly **event-driven**: order pipelines, audit logs, microservice decoupling, and real-time analytics all depend on reliable, ordered, replayable message delivery.

Managed streaming services solve this at scale, but teams often need:

1. **Transparent internals** — to understand partitions, offsets, consumer groups, and failure handling
2. **Operational simplicity** — SQL-backed persistence and familiar tooling
3. **End-to-end observability** — lag, throughput, retry/DLQ depth, and health in one place
4. **A extensible codebase** — to experiment with assignment strategies, retention, and delivery semantics

**StreamForge** addresses these needs by implementing a complete streaming control plane and storage layer with production patterns: atomic publishes, manual commits, exponential backoff retries, DLQ routing, structured logging, health checks, and a live dashboard.

---

## ✨ Features

### Core Streaming

| Feature | Description |
|---------|-------------|
| **Topics & Partitions** | Configurable partition count, keyed routing, log end offsets |
| **Producers** | Single and batch publish with atomic offset allocation |
| **Consumers** | Poll-based consume from assigned partitions |
| **Consumer Groups** | Join/leave, round-robin assignment, automatic rebalance |
| **Offset Management** | Commit, reset, recovery, acknowledgement, audit history |
| **Retry Queue** | Exponential backoff, max retry attempts, scheduled re-delivery |
| **Dead Letter Queue** | Failed message quarantine, reprocess, soft delete |

### Platform & Operations

| Feature | Description |
|---------|-------------|
| **Monitoring Service** | Platform metrics aggregation from PostgreSQL + Redis |
| **Health Checks** | PostgreSQL and Redis probes with latency |
| **WebSocket Hub** | Socket.io live event broadcast to dashboard |
| **Structured Logging** | JSON logs with request IDs (Pino) |
| **Graceful Shutdown** | SIGTERM/SIGINT drains HTTP, WebSocket, Redis, PostgreSQL |
| **Docker Compose** | Full stack: API, dashboard, PostgreSQL, Redis |
| **Benchmark Scripts** | Publish and consume throughput tooling |

---

## 🏗 System Architecture

```
                         ┌─────────────────────────────────────────────┐
                         │           StreamForge Platform              │
                         └─────────────────────────────────────────────┘

  Producers ──HTTP──▶  ┌──────────────┐  ◀──HTTP──  Consumers
                       │  Express API │
  Dashboard ──HTTP──▶  │  + Socket.io │  ──WS───▶  Dashboard
                       └──────┬───────┘
                              │
              ┌───────────────┼───────────────┐
              ▼               ▼               ▼
        ┌──────────┐   ┌──────────┐   ┌──────────────┐
        │ Modules  │   │  Redis   │   │  PostgreSQL  │
        │ Services │   │  Cache   │   │  (Durable    │
        │          │   │  Pub/Sub  │   │   Log)       │
        └──────────┘   └──────────┘   └──────────────┘
```

### Architecture Diagram

![System Architecture](docs/images/architecture.png)

> High-resolution diagram and screenshot placeholders: [`docs/images/`](docs/images/PLACEHOLDERS.md)

---

## 📐 High-Level Design (HLD)

StreamForge follows a **layered monorepo architecture**:

| Layer | Responsibility |
|-------|----------------|
| **apps/api** | HTTP routing, validation, DI, WebSocket hub |
| **apps/dashboard** | Operations UI, real-time metrics |
| **packages/modules** | Domain services (producer, consumer, groups, retry, DLQ, monitoring) |
| **packages/database** | Repositories, migrations, transactions |
| **packages/redis** | Cache, pub/sub, metrics, health |
| **packages/core** | Shared types, errors, constants |
| **packages/dto / validation** | API contracts and request schemas |

**Data flow principles:**

- PostgreSQL is the **system of record** for messages, offsets, groups, retry, and DLQ
- Redis accelerates **hot paths** (assignments, sessions, metrics) and **fans out events**
- API layer is **stateless** — horizontal scaling ready (Socket.io multi-instance requires Redis adapter at scale)

---

## 🔬 Low-Level Design (LLD)

### Publish Path

1. Validate request (Zod)
2. Resolve partition via `PartitionRouterService` (key hash or explicit partition)
3. `MessagePersistenceRepository.appendMessageAtomic()` in a transaction:
   - Lock partition row
   - Assign next offset
   - Insert into `messages`
   - Update `partitions.log_end_offset`
4. Publish Redis event `message.published`
5. Record publish latency metric

### Consume Path

1. Load member assignments from Redis cache (fallback PostgreSQL)
2. For each assigned partition, read from `committed_offsets` + fetch messages
3. Return batch to consumer (no auto-commit)
4. Consumer calls `/ack` → `AcknowledgementService` → `OffsetService.commitOffsets`

### Rebalance

1. Increment generation in `consumer_group_generations`
2. Round-robin assign partitions to active members
3. Persist in `partition_assignments`
4. Invalidate Redis assignment cache

### Retry / DLQ

1. Consumer reports failure → `RetryService.scheduleRetry`
2. Upsert `message_retry_records` with exponential `next_retry_at`
3. After max retries → insert `dead_letter_messages`, mark retry exhausted
4. Operators reprocess via `DlqService` → republish to target topic

---

## 🛠 Technology Stack

| Category | Technology |
|----------|------------|
| Runtime | Node.js 20+ |
| Language | TypeScript 5.7 |
| HTTP | Express.js 4 |
| Real-time | Socket.io 4 |
| Database | PostgreSQL 16 |
| Cache / Pub-Sub | Redis 7 (ioredis) |
| Frontend | React 19, Vite 6, Tailwind CSS 3 |
| Validation | Zod |
| Logging | Pino (structured JSON) |
| Package manager | pnpm workspaces |
| Containerization | Docker, Docker Compose |

---

## 📁 Folder Structure

```
streamforge/
├── apps/
│   ├── api/                      # HTTP gateway + WebSocket hub
│   │   ├── src/
│   │   │   ├── controllers/      # Request handlers
│   │   │   ├── routes/           # v1 route definitions
│   │   │   ├── middleware/       # Logging, validation, errors
│   │   │   ├── mappers/          # Domain → DTO mapping
│   │   │   ├── websocket/        # Socket.io hub
│   │   │   ├── di/               # Dependency injection container
│   │   │   ├── app.ts
│   │   │   └── main.ts
│   │   └── Dockerfile
│   └── dashboard/                # React operations UI
│       ├── src/
│       │   ├── pages/            # Dashboard, Topics, DLQ, etc.
│       │   ├── components/
│       │   ├── api/              # REST client
│       │   └── context/          # Socket.io provider
│       └── Dockerfile
├── packages/
│   ├── core/                     # Errors, types, Redis keys
│   ├── config/                   # Environment (Zod)
│   ├── database/                 # Repositories + migrations
│   ├── redis/                    # Cache, metrics, pub/sub, health
│   ├── modules/                  # Business logic services
│   ├── dto/                      # API response types
│   ├── validation/               # Request schemas
│   └── logging/                  # Pino logger factory
├── docker/
│   └── docker-compose.yml
├── docs/
│   ├── api-reference.md
│   ├── sequence-diagram.md
│   ├── deployment.md
│   ├── benchmark.md
│   ├── contributing.md
│   └── images/
├── scripts/
│   ├── benchmark-publish.ts
│   └── benchmark-consume.ts
├── .env.example
├── LICENSE
└── README.md
```

---

## 🗄 Database Schema

### Entity Overview

| Table | Purpose |
|-------|---------|
| `topics` | Topic metadata and configuration |
| `partitions` | Per-topic partitions with log end offset |
| `messages` | Durable message log (JSONB payload) |
| `consumer_groups` | Consumer group definitions |
| `consumer_group_members` | Active member sessions |
| `consumer_group_generations` | Rebalance generation tracking |
| `partition_assignments` | Member ↔ partition mapping |
| `committed_offsets` | Consumer group offset commits |
| `offset_commit_history` | Offset change audit trail |
| `message_retry_records` | Retry queue with backoff |
| `dead_letter_messages` | DLQ storage |
| `brokers` | Broker registry (extensibility) |

### ER Diagram

```mermaid
erDiagram
    topics ||--o{ partitions : has
    partitions ||--o{ messages : stores
    topics ||--o{ messages : contains

    consumer_groups ||--o{ consumer_group_members : has
    consumer_groups ||--o{ consumer_group_generations : tracks
    consumer_groups ||--o{ partition_assignments : owns
    consumer_groups ||--o{ committed_offsets : commits
    consumer_groups ||--o{ message_retry_records : retries
    consumer_groups ||--o{ dead_letter_messages : dlq

    consumer_group_members ||--o{ partition_assignments : assigned
    partitions ||--o{ partition_assignments : mapped
    partitions ||--o{ committed_offsets : tracked
    partitions ||--o{ message_retry_records : failed
    partitions ||--o{ dead_letter_messages : dead_lettered

    messages ||--o{ message_retry_records : references

    topics {
        uuid id PK
        text name UK
        int partition_count
        bool is_active
    }

    partitions {
        uuid id PK
        uuid topic_id FK
        int partition_index
        bigint log_end_offset
    }

    messages {
        bigint id PK
        uuid partition_id FK
        bigint offset
        jsonb payload
    }

    consumer_groups {
        uuid id PK
        text group_id UK
        text assignment_strategy
    }

    committed_offsets {
        uuid id PK
        uuid consumer_group_id FK
        uuid partition_id FK
        bigint committed_offset
    }
```

Migrations live in `packages/database/src/migrations/` (`001` – `005`).

---

## 📡 API Documentation

### Monitoring Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/metrics` | Platform throughput, lag, queues, latency |
| `GET` | `/health` | PostgreSQL + Redis health |
| `GET` | `/system/status` | Operational status + uptime |
| `GET` | `/topics/metrics` | Per-topic metrics |
| `GET` | `/consumers/metrics` | Per consumer group metrics |

### Domain Endpoints (`/api/v1`)

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/topics` | Create topic |
| `GET` | `/topics` | List topics |
| `POST` | `/publish` | Publish message |
| `POST` | `/publish/batch` | Batch publish |
| `POST` | `/groups` | Create consumer group |
| `POST` | `/groups/join` | Join + rebalance |
| `POST` | `/groups/leave` | Leave + rebalance |
| `GET` | `/groups/:id/status` | Group status |
| `POST` | `/consumers/register` | Register consumer |
| `POST` | `/consumers/subscribe` | Subscribe + rebalance |
| `GET` | `/consume` | Poll messages |
| `POST` | `/ack` | Commit offsets |
| `POST` | `/offsets/commit` | Explicit commit |
| `POST` | `/offsets/reset` | Reset offsets |
| `GET` | `/offsets/:consumerId` | Read offsets + lag |
| `POST` | `/retry` | Schedule retry |
| `GET` | `/retry/status` | Retry queue status |
| `GET` | `/dlq` | List DLQ messages |
| `POST` | `/dlq/reprocess` | Reprocess DLQ message |
| `DELETE` | `/dlq/:id` | Delete DLQ message |

**Full reference:** [`docs/api-reference.md`](docs/api-reference.md)

---

## 🔄 Sequence Diagrams

Detailed interaction flows:

- [Message publish](docs/sequence-diagram.md#1-message-publish-flow)
- [Consumer poll & ack](docs/sequence-diagram.md#2-consumer-poll--acknowledge-flow)
- [Group join & rebalance](docs/sequence-diagram.md#3-consumer-group-join--rebalance)
- [Retry & DLQ](docs/sequence-diagram.md#4-retry--dead-letter-queue-flow)
- [Monitoring & dashboard](docs/sequence-diagram.md#5-monitoring--real-time-dashboard)
- [Graceful shutdown](docs/sequence-diagram.md#6-graceful-shutdown)

---

## 🌊 Event Flow Diagrams

### End-to-End Event Flow

```mermaid
flowchart LR
    subgraph Produce
        P[Producer] -->|POST /publish| API[API]
        API --> PG[(PostgreSQL)]
        API --> R1[Redis Pub/Sub]
    end

    subgraph Consume
        C[Consumer] -->|GET /consume| API
        API --> PG
        C -->|POST /ack| API
        API --> PG
        API --> R2[Redis Metrics]
    end

    subgraph Observe
        R1 --> WS[WebSocket Hub]
        WS --> D[Dashboard]
        API --> D
    end
```

### Failure Handling Flow

```mermaid
flowchart TD
    A[Message Consumed] --> B{Processing OK?}
    B -->|Yes| C[POST /ack]
    B -->|No| D[POST /retry]
    D --> E{Retries left?}
    E -->|Yes| F[Schedule backoff]
    E -->|No| G[Move to DLQ]
    G --> H{Operator action}
    H -->|Reprocess| I[POST /dlq/reprocess]
    H -->|Delete| J[DELETE /dlq/:id]
    I --> A
```

---

## 📬 Message Lifecycle

```
┌─────────┐    publish     ┌──────────────┐    consume     ┌───────────┐
│ Created │───────────────▶│   Stored in  │───────────────▶│ Delivered │
│         │                │   partition  │                │ to member │
└─────────┘                └──────────────┘                └─────┬─────┘
                                                                 │
                    ┌────────────────────────────────────────────┤
                    ▼                    ▼                       ▼
              ┌──────────┐        ┌────────────┐          ┌───────────┐
              │   Acked  │        │   Retry    │          │    DLQ    │
              │ (commit) │        │  (backoff) │          │ (exhaust) │
              └──────────┘        └────────────┘          └───────────┘
```

| Stage | Storage | Description |
|-------|---------|-------------|
| **Published** | `messages` + `partitions` | Atomic append with monotonic offset |
| **Delivered** | — | Returned in consume response, not yet committed |
| **Committed** | `committed_offsets` | Durably tracked after `/ack` |
| **Retry scheduled** | `message_retry_records` | Exponential backoff, max 3 attempts |
| **Dead lettered** | `dead_letter_messages` | Manual reprocess or delete |

---

## 🚀 Installation Guide

### Prerequisites

| Requirement | Version |
|-------------|---------|
| Node.js | ≥ 20 |
| pnpm | ≥ 9 |
| Docker | Latest |
| Docker Compose | v2 |

Optional: PostgreSQL 16 and Redis 7 installed locally (Docker recommended).

### Environment Variables

Copy and edit the example file:

```bash
cp .env.example .env
```

| Variable | Default | Description |
|----------|---------|-------------|
| `NODE_ENV` | `development` | Runtime environment |
| `LOG_LEVEL` | `info` | Pino log level |
| `SERVICE_NAME` | `streamforge-api` | Service identifier in logs |
| `PORT` | `8080` | API listen port |
| `HOST` | `0.0.0.0` | Bind address |
| `DATABASE_URL` | — | PostgreSQL connection string |
| `PG_POOL_MAX` | `20` | Connection pool size |
| `PG_POOL_MIN` | `2` | Minimum pool connections |
| `REDIS_URL` | — | Redis connection string |
| `REDIS_KEY_PREFIX` | `streamforge:` | Key namespace |
| `CORS_ORIGIN` | `http://localhost:5173` | Dashboard origin |
| `METRICS_BROADCAST_INTERVAL_MS` | `5000` | WebSocket metrics interval |
| `BROKER_ID` | `broker-1` | Broker identifier |

Dashboard (`apps/dashboard/.env.example`):

| Variable | Default | Description |
|----------|---------|-------------|
| `VITE_API_URL` | `http://localhost:8080` | REST API base URL |
| `VITE_WS_URL` | `http://localhost:8080` | Socket.io server URL |

### Local Setup

```bash
# 1. Clone
git clone https://github.com/your-org/streamforge.git
cd streamforge

# 2. Install dependencies
pnpm install

# 3. Configure environment
cp .env.example .env

# 4. Start infrastructure
docker compose -f docker/docker-compose.yml up postgres redis -d

# 5. Run migrations
pnpm migrate
```

### PostgreSQL Setup

**Docker (recommended):**

```bash
docker compose -f docker/docker-compose.yml up postgres -d
```

Default credentials (development only):

- **Host:** `localhost:5432`
- **Database:** `streamforge`
- **User / Password:** `streamforge` / `streamforge`

**Connection string:**

```
DATABASE_URL=postgresql://streamforge:streamforge@localhost:5432/streamforge
```

### Redis Setup

```bash
docker compose -f docker/docker-compose.yml up redis -d
```

```
REDIS_URL=redis://localhost:6379
```

### Running the Backend

```bash
pnpm dev          # Development (tsx watch)
pnpm --filter @streamforge/api start   # Production build
```

API available at **http://localhost:8080**

### Running the Frontend

```bash
cp apps/dashboard/.env.example apps/dashboard/.env
pnpm dev:dashboard
```

Dashboard at **http://localhost:5173**

### Running with Docker

Full stack (API + dashboard + PostgreSQL + Redis):

```bash
docker compose -f docker/docker-compose.yml up --build
```

| Service | URL |
|---------|-----|
| API | http://localhost:8080 |
| Dashboard | http://localhost:4173 |
| PostgreSQL | localhost:5432 |
| Redis | localhost:6379 |

See [`docs/deployment.md`](docs/deployment.md) for production deployment.

---

## 🧪 Sample API Requests

### Create a topic

```bash
curl -X POST http://localhost:8080/api/v1/topics \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "orders.created",
    "partition_count": 4
  }'
```

### Publish a message

```bash
curl -X POST http://localhost:8080/api/v1/publish \
  -H 'Content-Type: application/json' \
  -d '{
    "topic": "orders.created",
    "key": "order-1001",
    "payload": { "order_id": "1001", "amount": 249.99 }
  }'
```

### Create consumer group & join

```bash
curl -X POST http://localhost:8080/api/v1/groups \
  -H 'Content-Type: application/json' \
  -d '{ "group_id": "fulfillment-workers", "assignment_strategy": "round_robin" }'

curl -X POST http://localhost:8080/api/v1/groups/join \
  -H 'Content-Type: application/json' \
  -d '{
    "group_id": "fulfillment-workers",
    "member_id": "worker-1",
    "topics": ["orders.created"]
  }'
```

### Consume & acknowledge

```bash
curl 'http://localhost:8080/api/v1/consume?group_id=fulfillment-workers&member_id=worker-1'

curl -X POST http://localhost:8080/api/v1/ack \
  -H 'Content-Type: application/json' \
  -d '{
    "group_id": "fulfillment-workers",
    "member_id": "worker-1",
    "offsets": [{ "topic": "orders.created", "partition_index": 0, "offset": 1 }]
  }'
```

### Platform metrics

```bash
curl -s http://localhost:8080/metrics | jq .
curl -s http://localhost:8080/system/status | jq .
curl -s http://localhost:8080/health | jq .
```

---

## 📸 Screenshots

> Placeholder images below. Replace with actual captures — see [`docs/images/PLACEHOLDERS.md`](docs/images/PLACEHOLDERS.md).

| Dashboard Overview | Topics Metrics |
|:---:|:---:|
| ![Dashboard Overview](docs/images/dashboard-overview.png) | ![Topics Page](docs/images/topics-page.png) |

| System Health | Live Event Stream |
|:---:|:---:|
| ![System Health](docs/images/system-health.png) | ![Live Events](docs/images/live-events.png) |

---

## 📊 Performance Benchmarks

Built-in scripts:

```bash
pnpm benchmark:publish -- --topic orders.created --count 5000 --concurrency 20
pnpm benchmark:consume -- --group bench-workers --member worker-1 --topic orders.created
```

### Sample Results (Reference Hardware)

| Scenario | Throughput |
|----------|------------|
| Publish (concurrency 20, 5k msgs) | ~595 msg/s |
| Consume + ack loop | ~180–195 msg/s |
| API p99 latency (moderate load) | ~28 ms |

Full methodology and load testing guide: [`docs/benchmark.md`](docs/benchmark.md)

---

## 📈 Monitoring Dashboard

The React dashboard (`apps/dashboard`) provides:

| Page | Metrics |
|------|---------|
| **Dashboard** | Throughput, lag, queue depth, uptime, live events |
| **Topics** | Partition count, message volume, per-topic lag |
| **Consumer Groups** | Members, assignments, lag |
| **Consumers** | Active sessions, consume latency |
| **Retry Queue** | Pending retry depth |
| **Dead Letter Queue** | DLQ messages, failure reasons |
| **System Health** | PostgreSQL, Redis, API, WebSocket status |

**Real-time updates:** Socket.io event `live:event` on path `/socket.io`

---

## 🔒 Security Considerations

| Area | Current State | Production Recommendation |
|------|---------------|---------------------------|
| **Authentication** | Not implemented | Add API keys, JWT, or mTLS |
| **Authorization** | Open endpoints | RBAC per topic/group |
| **Transport** | HTTP | Terminate TLS at load balancer |
| **Secrets** | `.env` files | Use vault / K8s secrets |
| **Input validation** | Zod schemas | Keep strict; limit payload size (6 MB JSON) |
| **SQL injection** | Parameterized queries | Maintain repository pattern |
| **CORS** | Configurable origin | Restrict to known dashboard domains |
| **Rate limiting** | Not implemented | Add at gateway (nginx, API gateway) |

---

## 📈 Scalability Considerations

| Dimension | Strategy |
|-----------|----------|
| **Throughput** | Increase partitions; batch publish; scale API replicas |
| **Consumers** | More members in group → rebalance partitions |
| **Storage** | PostgreSQL partitioning / archival by retention |
| **Redis** | Managed Redis cluster; key prefix per tenant |
| **WebSocket** | Redis adapter for Socket.io multi-node (future) |
| **Read replicas** | Route monitoring queries to replica (future) |

Bottlenecks under load: PostgreSQL pool size, partition row locks during publish, Redis command latency.

---

## 🧠 Design Decisions

| Decision | Rationale |
|----------|-----------|
| **PostgreSQL as log store** | ACID transactions, familiar ops, easy querying for DLQ/retry |
| **Poll-based consume** | Simple HTTP semantics; easy to debug and load-balance |
| **Manual commit (`/ack`)** | At-least-once delivery with explicit consumer control |
| **Redis for cache + pub/sub** | Low-latency assignments and live dashboard events |
| **Monorepo (pnpm)** | Shared types across API, modules, and dashboard contracts |
| **Zod validation** | Single source of truth for request shape |
| **No Kafka protocol** | Focus on streaming *semantics* over wire protocol compatibility |

---

## ⚖️ Trade-offs

| Choice | Benefit | Cost |
|--------|---------|------|
| SQL log vs custom segment files | Queryability, transactions | Lower peak throughput vs optimized log |
| HTTP vs binary protocol | Universal tooling | Higher per-message overhead |
| Poll vs push consumers | Simple scaling | Higher latency vs long-poll/stream |
| Single broker model | Operational simplicity | No native multi-broker replication yet |
| JSON payloads | Developer ergonomics | Larger storage vs Avro/Protobuf |

---

## 🔮 Future Improvements

- [ ] Prometheus `/metrics` exposition format
- [ ] Authentication & authorization (API keys, RBAC)
- [ ] Schema registry (Avro / JSON Schema)
- [ ] Kafka protocol adapter
- [ ] Multi-broker replication
- [ ] Compaction topics
- [ ] Exactly-once semantics (idempotent producer)
- [ ] Socket.io Redis adapter for horizontal API scaling
- [ ] Integration test suite with Testcontainers
- [ ] Message retention enforcement job

---

## 🐛 Common Errors & Troubleshooting

| Error | Cause | Fix |
|-------|-------|-----|
| `Invalid configuration: DATABASE_URL` | Missing `.env` | Copy `.env.example`, set `DATABASE_URL` |
| `ECONNREFUSED :5432` | PostgreSQL not running | `docker compose ... up postgres -d` |
| `ECONNREFUSED :6379` | Redis not running | `docker compose ... up redis -d` |
| `TOPIC_NOT_FOUND` | Topic not created | `POST /api/v1/topics` first |
| `GROUP_NOT_FOUND` | Group not created | `POST /api/v1/groups` first |
| `PARTITION_NOT_ASSIGNED` | Member not joined/subscribed | Join group + subscribe |
| `REBALANCE_IN_PROGRESS` | Concurrent rebalance | Retry after rebalance completes |
| Dashboard WebSocket offline | CORS / wrong URL | Set `CORS_ORIGIN`, `VITE_WS_URL` |
| Migration failures | Schema drift | Run migrations in order; check logs |

**Debug checklist:**

```bash
curl http://localhost:8080/health
docker compose -f docker/docker-compose.yml ps
pnpm migrate
```

---

## ✅ Testing Guide

### Manual Smoke Test

```bash
# Health
curl -f http://localhost:8080/health

# Create → publish → consume flow (see Sample API Requests)

# Metrics
curl -s http://localhost:8080/metrics | jq .data.throughput
```

### Type Checking & Build

```bash
pnpm run typecheck
pnpm run build
```

### Benchmarks as Load Tests

```bash
pnpm benchmark:publish -- --count 1000 --concurrency 10
```

### Planned Automated Tests

Integration tests with Testcontainers (PostgreSQL + Redis) are listed under [Future Improvements](#-future-improvements). Contributions welcome — see [`docs/contributing.md`](docs/contributing.md).

---

## 🤝 Contributing

We welcome contributions! Please read [`docs/contributing.md`](docs/contributing.md) for:

- Development setup
- Code conventions
- Pull request process
- Migration guidelines

---

## 📄 License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.

---

<p align="center">
  Built with ❤️ for engineers learning and operating event-driven systems.
</p>
