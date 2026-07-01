# Contributing to StreamForge

Thank you for your interest in contributing. This guide covers local development, conventions, and the pull request process.

---

## Code of Conduct

Be respectful, constructive, and professional. We aim to maintain a welcoming environment for all contributors.

---

## Getting Started

### Prerequisites

- Node.js **20+**
- pnpm **9+**
- Docker & Docker Compose
- PostgreSQL 16 and Redis 7 (via Docker or local)

### Fork & Clone

```bash
git clone https://github.com/<your-username>/streamforge.git
cd streamforge
pnpm install
cp .env.example .env
```

### Start Development Stack

```bash
docker compose -f docker/docker-compose.yml up postgres redis -d
pnpm migrate
pnpm dev              # API → http://localhost:8080
pnpm dev:dashboard    # Dashboard → http://localhost:5173
```

---

## Project Structure

```
streamforge/
├── apps/
│   ├── api/           # Express HTTP gateway + Socket.io
│   └── dashboard/     # React operations UI
├── packages/
│   ├── core/          # Domain types, errors, constants
│   ├── config/        # Environment configuration (Zod)
│   ├── database/      # PostgreSQL repositories + migrations
│   ├── redis/         # Cache, pub/sub, metrics, health
│   ├── modules/       # Business logic services
│   ├── dto/           # API response shapes
│   ├── validation/    # Zod request schemas
│   └── logging/       # Structured logging (Pino)
├── docker/            # Docker Compose
├── docs/              # Documentation
└── scripts/           # Benchmark utilities
```

---

## Architecture Conventions

Follow the established layered pattern:

```
HTTP Request
  → validation (Zod)
  → controller
  → service (packages/modules)
  → repository (packages/database | packages/redis)
  → PostgreSQL / Redis
```

**Rules:**

- Controllers stay thin — no business logic
- Services orchestrate transactions and domain rules
- Repositories encapsulate SQL and Redis commands
- DTOs define external API contracts (snake_case JSON)
- Internal TypeScript uses camelCase

---

## Coding Standards

- **TypeScript strict mode** — no `any` without justification
- **Minimal scope** — focused diffs, no unrelated refactors
- **Match existing style** — naming, imports, error handling
- **Structured logging** — use `@streamforge/logging`, not `console.log` in production paths
- **Errors** — throw typed `AppError` subclasses from `@streamforge/core`

### Commit Messages

Use [Conventional Commits](https://www.conventionalcommits.org/):

```
feat(consumer): add batch ack support
fix(retry): correct backoff calculation for max attempts
docs(readme): add deployment section
chore(deps): bump socket.io to 4.8.1
```

### Branch Naming

```
feat/monitoring-prometheus-export
fix/dlq-reprocess-idempotency
docs/api-reference-update
```

---

## Database Changes

1. Add a new sequential migration in `packages/database/src/migrations/`
2. Name format: `00N_description.sql`
3. Include indexes for new query patterns
4. Run `pnpm migrate` locally
5. Document schema changes in README / docs

**Never** edit applied migrations in shared branches.

---

## Pull Request Process

1. Create a feature branch from `main`
2. Make changes with tests where applicable
3. Run quality checks:

```bash
pnpm run typecheck
pnpm run build
```

4. Open a PR with:
   - **Summary** — what and why
   - **Test plan** — steps to verify
   - **Screenshots** — for dashboard changes

5. Address review feedback
6. Squash or merge per maintainer preference

### PR Checklist

- [ ] Typecheck passes
- [ ] Build passes
- [ ] Migrations included (if schema changed)
- [ ] API docs updated (if endpoints changed)
- [ ] No secrets committed
- [ ] `.env.example` updated (if new env vars)

---

## Adding API Endpoints

1. Zod schema → `packages/validation`
2. DTO → `packages/dto`
3. Service method → `packages/modules`
4. Repository (if needed) → `packages/database` or `packages/redis`
5. Controller + mapper → `apps/api`
6. Route → `apps/api/src/routes/v1.routes.ts`
7. Document → `docs/api-reference.md`

---

## Reporting Issues

Include:

- StreamForge version / commit SHA
- Steps to reproduce
- Expected vs actual behavior
- Logs (redact secrets)
- Environment (OS, Node version, Docker)

---

## License

By contributing, you agree that your contributions will be licensed under the [MIT License](../LICENSE).

---

## Questions?

Open a GitHub Discussion or Issue. For architecture questions, refer to [sequence-diagram.md](./sequence-diagram.md) and the main [README](../README.md).
