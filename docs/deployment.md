# Deployment Guide

Production deployment guide for StreamForge.

---

## Deployment Topologies

### Single-Node (Development / PoC)

```
┌─────────────┐     ┌──────────┐     ┌─────────┐
│  Dashboard  │────▶│   API    │────▶│ Postgres│
│   (nginx)   │     │ + Socket │     │  Redis  │
└─────────────┘     └──────────┘     └─────────┘
```

Use `docker compose -f docker/docker-compose.yml up --build`.

### Production (Recommended Baseline)

| Component | Recommendation |
|-----------|----------------|
| API | 2+ replicas behind load balancer |
| PostgreSQL | Managed service (RDS, Cloud SQL) with backups |
| Redis | Managed Redis (ElastiCache, Memorystore) with persistence optional |
| Dashboard | Static CDN or nginx container |
| Migrations | Run as CI/CD job before rollout |

---

## Docker Compose (Full Stack)

```bash
docker compose -f docker/docker-compose.yml up --build -d
```

**Services:**

| Service | Port | Health Check |
|---------|------|--------------|
| `api` | 8080 | `GET /health` |
| `dashboard` | 4173 | `GET /health` (nginx) |
| `postgres` | 5432 | `pg_isready` |
| `redis` | 6379 | `redis-cli ping` |

---

## Environment Variables (Production)

| Variable | Required | Example | Notes |
|----------|----------|---------|-------|
| `NODE_ENV` | Yes | `production` | Enables production logging |
| `DATABASE_URL` | Yes | `postgresql://user:pass@host:5432/streamforge` | Use TLS in prod |
| `REDIS_URL` | Yes | `redis://:password@host:6379` | Use TLS/auth in prod |
| `PORT` | No | `8080` | Container port |
| `HOST` | No | `0.0.0.0` | Bind address |
| `LOG_LEVEL` | No | `info` | `warn` in high-traffic prod |
| `CORS_ORIGIN` | Yes | `https://dashboard.example.com` | Dashboard origin |
| `METRICS_BROADCAST_INTERVAL_MS` | No | `5000` | WebSocket metrics interval |
| `PG_POOL_MAX` | No | `20` | Scale with DB capacity |
| `REDIS_KEY_PREFIX` | No | `streamforge:` | Namespace keys per env |

Copy from `.env.example` and never commit secrets.

---

## Database Migrations

Run before starting new API versions:

```bash
pnpm migrate
# or inside CI:
pnpm --filter @streamforge/database migrate
```

Migrations are sequential SQL files in `packages/database/src/migrations/`.

---

## API Container Build

```bash
docker build -f apps/api/Dockerfile -t streamforge-api:latest .
```

**Entrypoint:** `node apps/api/dist/main.js`

**Graceful shutdown:** API handles `SIGTERM` / `SIGINT`:
1. Stop accepting HTTP connections
2. Close Socket.io hub
3. Drain Redis clients
4. Close PostgreSQL pool

Configure Kubernetes `terminationGracePeriodSeconds: 30` minimum.

---

## Dashboard Container Build

```bash
docker build -f apps/dashboard/Dockerfile \
  --build-arg VITE_API_URL=https://api.example.com \
  --build-arg VITE_WS_URL=https://api.example.com \
  -t streamforge-dashboard:latest .
```

Dashboard is a static Vite build served by nginx. API URL is baked at build time.

---

## Kubernetes (Sketch)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: streamforge-api
spec:
  replicas: 2
  template:
    spec:
      containers:
        - name: api
          image: streamforge-api:latest
          ports:
            - containerPort: 8080
          envFrom:
            - secretRef:
                name: streamforge-secrets
          livenessProbe:
            httpGet:
              path: /health
              port: 8080
            initialDelaySeconds: 15
          readinessProbe:
            httpGet:
              path: /health
              port: 8080
          lifecycle:
            preStop:
              exec:
                command: ["sh", "-c", "sleep 5"]
```

**Notes:**
- Use sticky sessions only if required; Socket.io works with polling fallback
- Prefer Redis adapter for Socket.io when scaling API horizontally (future enhancement)
- Run migrations as a Kubernetes Job

---

## CI/CD Checklist

- [ ] `pnpm install --frozen-lockfile`
- [ ] `pnpm run typecheck`
- [ ] `pnpm run build`
- [ ] `pnpm migrate` (staging/prod)
- [ ] Integration smoke test (`/health`, publish, consume)
- [ ] Rolling deploy with health gate

---

## Observability in Production

| Endpoint | Use |
|----------|-----|
| `GET /health` | Liveness / readiness |
| `GET /metrics` | Dashboards, alerting |
| `GET /system/status` | Status page |
| Structured logs | JSON via Pino (`LOG_LEVEL`) |
| Socket.io `live:event` | Real-time ops dashboard |

---

## Backup & Recovery

| Asset | Strategy |
|-------|----------|
| PostgreSQL | Daily snapshots + PITR |
| Redis | Optional; cache/session data is rebuildable |
| Offsets | Stored in PostgreSQL (`committed_offsets`) |
| DLQ | PostgreSQL; monitor `dead_letter_messages` |

---

## Rollback

1. Scale new API version to 0
2. Deploy previous image tag
3. Do **not** rollback migrations unless migration is backward-compatible
4. Verify `/health` and consumer lag metrics

See [benchmark.md](./benchmark.md) for capacity planning and [contributing.md](./contributing.md) for release process.
