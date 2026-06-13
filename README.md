# StreamForge — Distributed Event Streaming Platform

Production-grade event streaming platform (Kafka-inspired) built with Node.js, TypeScript, PostgreSQL, and Redis.

## Modules

**Producer:** create/list topics, publish, batch publish, atomic offset + persistence, Redis metrics fan-out.

**Consumer:** register, subscribe, consume from assigned partitions, ack/commit offsets, offset lag reading, Redis session + assignment cache.

**Consumer Groups:** create/join/leave groups, round-robin partition assignment, automatic rebalance on join/leave/crash, group status monitoring.

## Quick Start

```bash
# Start infrastructure
docker compose -f docker/docker-compose.yml up postgres redis -d

# Install dependencies
pnpm install

# Configure environment
cp .env.example .env

# Run migrations
pnpm migrate

# Start API (dev)
pnpm dev
```

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | `/api/v1/topics` | Create topic |
| GET | `/api/v1/topics` | List topics |
| POST | `/api/v1/publish` | Publish message |
| POST | `/api/v1/publish/batch` | Batch publish |
| POST | `/api/v1/groups` | Create consumer group |
| POST | `/api/v1/groups/join` | Join group + round-robin rebalance |
| POST | `/api/v1/groups/leave` | Leave group + rebalance |
| GET | `/api/v1/groups/:id/status` | Group status + assignments + lag |
| POST | `/api/v1/consumers/register` | Register consumer in group |
| POST | `/api/v1/consumers/subscribe` | Subscribe to topics + rebalance |
| GET | `/api/v1/consume` | Poll messages from assigned partitions |
| POST | `/api/v1/ack` | Commit processed offsets |
| GET | `/api/v1/consumers/offsets` | View group offsets and lag |

## Example

```bash
curl -X POST http://localhost:8080/api/v1/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"orders.created","partition_count":4}'

curl -X POST http://localhost:8080/api/v1/publish \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders.created","key":"order-1","payload":{"order_id":"1","amount":99.99}}'

curl -X POST http://localhost:8080/api/v1/groups \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"fulfillment-workers","assignment_strategy":"round_robin"}'

curl -X POST http://localhost:8080/api/v1/groups/join \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"fulfillment-workers","member_id":"worker-1","topics":["orders.created"]}'

curl -X POST http://localhost:8080/api/v1/groups/join \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"fulfillment-workers","member_id":"worker-2","topics":["orders.created"]}'

curl http://localhost:8080/api/v1/groups/fulfillment-workers/status

curl -X POST http://localhost:8080/api/v1/consumers/register \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"fulfillment-workers","member_id":"worker-1","client_id":"fulfillment"}'

curl -X POST http://localhost:8080/api/v1/consumers/subscribe \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"fulfillment-workers","member_id":"worker-1","topics":["orders.created"]}'

curl 'http://localhost:8080/api/v1/consume?group_id=fulfillment-workers&member_id=worker-1'

curl -X POST http://localhost:8080/api/v1/ack \
  -H 'Content-Type: application/json' \
  -d '{"group_id":"fulfillment-workers","member_id":"worker-1","offsets":[{"topic":"orders.created","partition_index":0,"offset":1}]}'
```

## Project Structure

Monorepo with `apps/api` (HTTP gateway) and shared `packages/*` (core, database, modules, etc.).
