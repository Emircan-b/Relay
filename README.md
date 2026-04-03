# Relay

A PostgreSQL-backed distributed task queue built with Go.

Relay lets you enqueue, schedule, and process background jobs through a clean HTTP API. Jobs are picked up by a concurrent worker pool using PostgreSQL's `SELECT ... FOR UPDATE SKIP LOCKED` for safe, lock-free distribution across multiple consumers — no Redis or RabbitMQ required.

---

## Why Relay?

Most task queues rely on Redis or a dedicated message broker. Relay takes a different approach: it uses **PostgreSQL as the only backing store**, which means:

- **No extra infrastructure** — if you already run Postgres, you're set
- **Transactional guarantees** — jobs are enqueued inside the same ACID transactions as your data
- **Exactly-once delivery** — `SKIP LOCKED` ensures no two workers process the same job

---

## Features

| Feature | Description |
|---------|-------------|
| **REST API** | 7 JSON endpoints for enqueuing, listing, deleting, and retrying jobs |
| **Worker Pool** | Per-queue configurable concurrency with long-polling |
| **Priority Queues** | Higher-priority jobs are always processed first |
| **Scheduled Jobs** | Enqueue with a future `scheduled_at` timestamp |
| **Retry & Backoff** | Exponential backoff with ±25% jitter, configurable max attempts |
| **Dead-Letter Queue** | Jobs that exhaust retries move to `dead` status for inspection |
| **Idempotency** | Optional `idempotency_key` prevents duplicate job creation |
| **Prometheus Metrics** | Custom registry — enqueue/complete/fail counters, duration histograms |
| **Web Dashboard** | Server-rendered HTML overview with auto-refresh |
| **Graceful Shutdown** | HTTP server drains, workers finish in-flight jobs, then DB pool closes |

---

## Quick Start

### Prerequisites

- **Go 1.22+**
- **Docker** (for PostgreSQL)

### Option A: Docker Compose (easiest)

```bash
docker compose up --build
```

PostgreSQL and the Relay server start together. Migrations run automatically.  
Open **http://localhost:8080/dashboard** in your browser.

### Option B: Run locally

```bash
# 1. Start PostgreSQL
docker compose up postgres -d

# 2. Start the Relay server
RELAY_CONFIG_PATH=./relay.yaml go run ./cmd/relay

# 3. Enqueue sample jobs (in another terminal)
go run ./examples/producer
```

---

## API Reference

Base URL: `http://localhost:8080`  
All responses are JSON. Errors return `{"error": "message"}`.

### `POST /jobs` — Enqueue a job

```bash
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "email",
    "type": "send_email",
    "priority": 10,
    "payload": {"to": "alice@example.com", "subject": "Welcome!"}
  }'
```

**Response:** `201 Created`

```json
{
  "id": "a1b2c3d4-...",
  "queue": "email",
  "type": "send_email",
  "status": "pending",
  "priority": 10,
  "attempt": 0,
  "max_attempts": 3,
  "payload": {"to": "alice@example.com", "subject": "Welcome!"},
  "created_at": "2026-04-03T12:00:00Z",
  "scheduled_at": "2026-04-03T12:00:00Z"
}
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `queue` | string | *required* | Queue name (e.g. `"email"`, `"reports"`) |
| `type` | string | *required* | Job type — must match a registered handler |
| `payload` | object | `{}` | Arbitrary JSON data passed to the handler |
| `priority` | int | `0` | Higher = processed first |
| `max_attempts` | int | `3` | Max execution attempts before dead-lettering |
| `scheduled_at` | string | now | RFC 3339 timestamp for delayed execution |
| `idempotency_key` | string | — | Prevents duplicate jobs with the same key |

### `GET /jobs/{id}` — Get a job

```bash
curl http://localhost:8080/jobs/a1b2c3d4-...
```

### `GET /jobs` — List jobs

```bash
curl "http://localhost:8080/jobs?queue=email&status=pending&limit=10&offset=0"
```

All query parameters are optional.

### `DELETE /jobs/{id}` — Delete a pending job

```bash
curl -X DELETE http://localhost:8080/jobs/a1b2c3d4-...
```

Returns `204` on success, `409` if the job is not in `pending` status.

### `POST /jobs/{id}/retry` — Retry a failed or dead job

```bash
curl -X POST http://localhost:8080/jobs/a1b2c3d4-.../retry
```

Resets the job to `pending` so workers pick it up again.

### `GET /queues` — Queue statistics

```bash
curl http://localhost:8080/queues
```

```json
[
  {"queue": "email", "pending": 3, "running": 1, "completed": 42, "failed": 0, "dead": 0},
  {"queue": "reports", "pending": 0, "running": 0, "completed": 7, "failed": 1, "dead": 0}
]
```

### `GET /healthz` — Health check

```bash
curl http://localhost:8080/healthz
# {"status":"ok"}
```

### Other endpoints

| Path | Description |
|------|-------------|
| `GET /dashboard` | Web dashboard (HTML) |
| `GET /metrics` | Prometheus metrics |

---

## Job Lifecycle

```
                          ┌──────────┐
                   enqueue│          │
             ────────────►│ pending  │◄──────────────┐
                          │          │               │
                          └────┬─────┘          retry (manual
                               │               or automatic)
                          worker picks up            │
                               │                     │
                          ┌────▼─────┐          ┌────┴─────┐
                          │          │  failure  │          │
                          │ running  ├─────────►│  failed  │
                          │          │          │          │
                          └────┬─────┘          └────┬─────┘
                               │                     │
                          success               max attempts
                               │               exhausted
                          ┌────▼─────┐          ┌────▼─────┐
                          │          │          │          │
                          │completed │          │   dead   │
                          │          │          │          │
                          └──────────┘          └──────────┘
```

---

## Configuration

Relay loads config from **environment variables**, with an optional **YAML file** overlay.

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `RELAY_DATABASE_URL` | `postgres://relay:relay@localhost:5432/relay?sslmode=disable` | PostgreSQL connection string |
| `RELAY_PORT` | `8080` | HTTP server port |
| `RELAY_DEFAULT_MAX_ATTEMPTS` | `3` | Default retry limit for new jobs |
| `RELAY_SHUTDOWN_TIMEOUT` | `30s` | Grace period for in-flight work on shutdown |
| `RELAY_CONFIG_PATH` | — | Path to YAML config file |

### YAML Config

```yaml
database_url: postgres://relay:relay@localhost:5432/relay?sslmode=disable
server_port: 8080
default_max_attempts: 5
shutdown_timeout: 30s

queues:
  email:
    concurrency: 10
    poll_interval: 500ms
  reports:
    concurrency: 3
    poll_interval: 2s
  media:
    concurrency: 5
    poll_interval: 1s
```

> **Note:** Workers only poll queues listed in `queues`. If a queue isn't configured, its jobs stay pending.

---

## Writing a Handler

Register a handler to process a job type:

```go
// In your handler package:
type SendEmailHandler struct {
    Mailer MailService
    Logger *slog.Logger
}

func (h *SendEmailHandler) Execute(ctx context.Context, job store.Job) error {
    var payload struct {
        To      string `json:"to"`
        Subject string `json:"subject"`
    }
    if err := json.Unmarshal(job.Payload, &payload); err != nil {
        return err // job will be retried
    }

    return h.Mailer.Send(ctx, payload.To, payload.Subject)
}
```

```go
// In main.go, register it:
registry.Register("send_email", &handler.SendEmailHandler{
    Mailer: mailer,
    Logger: logger,
})
```

If `Execute` returns an error, the job is retried with exponential backoff. After `max_attempts` failures, it moves to `dead` status.

---

## Testing

```bash
# Unit tests — fast, no Docker
go test ./internal/api/... ./internal/worker/... -v

# Store integration tests — spins up PostgreSQL via testcontainers
go test ./internal/store/... -v -count=1

# End-to-end tests — full enqueue → process → verify cycle
go test -tags=integration ./internal/ -v -count=1

# Everything at once
go test -tags=integration ./... -v -count=1
```

**Test coverage:** 45 tests across 4 suites (API handlers, backoff, store, E2E).

---

## Project Structure

```
.
├── cmd/relay/main.go                  # Entrypoint — wires all components
├── internal/
│   ├── api/
│   │   ├── handlers.go                # HTTP handler implementations
│   │   ├── handlers_test.go           # Handler unit tests (mock store)
│   │   ├── middleware.go              # Request logging & panic recovery
│   │   └── routes.go                  # Router setup & middleware chain
│   ├── config/config.go               # Env + YAML configuration
│   ├── dashboard/
│   │   ├── dashboard.go               # Dashboard HTTP handler
│   │   └── templates/dashboard.html   # Embedded HTML template
│   ├── handler/
│   │   ├── handler.go                 # Handler interface & registry
│   │   └── examples.go               # Example handlers (email, report, image)
│   ├── metrics/metrics.go             # Prometheus collectors
│   ├── store/
│   │   ├── job.go                     # Domain model & types
│   │   ├── store.go                   # Store interface (10 methods)
│   │   ├── postgres.go                # PostgreSQL implementation
│   │   └── postgres_test.go           # 23 integration tests
│   ├── worker/
│   │   ├── worker.go                  # Worker pool (errgroup-based)
│   │   ├── backoff.go                 # Exponential backoff with jitter
│   │   └── backoff_test.go            # Backoff unit tests
│   └── integration_test.go            # E2E integration tests
├── migrations/
│   ├── 000001_create_jobs_table.up.sql
│   └── 000001_create_jobs_table.down.sql
├── examples/producer/main.go          # Sample job producer
├── docker-compose.yml                 # PostgreSQL + Relay
├── Dockerfile                         # Multi-stage build
└── relay.yaml                         # Queue configuration
```

---

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Language | Go 1.22+ (stdlib `net/http` with path patterns) |
| Database | PostgreSQL 16 |
| Driver | pgx/v5 + pgxpool |
| Migrations | golang-migrate (run via Go API on startup) |
| Metrics | prometheus/client_golang (custom registry) |
| Concurrency | golang.org/x/sync/errgroup |
| Config | Environment variables + gopkg.in/yaml.v3 |
| Testing | testcontainers-go (real PostgreSQL in tests) |
| Container | Multi-stage Docker build (Alpine) |

---

## Design Decisions

**Why PostgreSQL instead of Redis?**  
Relay is designed for use cases where you already have PostgreSQL. Using `FOR UPDATE SKIP LOCKED` (available since Postgres 9.5) gives us efficient, lock-free job distribution without adding another piece of infrastructure.

**Why no ORM?**  
Raw SQL with pgx gives full control over the queries — particularly the CTE-based `FetchNext` that atomically selects and locks a job in a single round-trip.

**Why interfaces everywhere?**  
Every component depends on an interface (`Store`, `Handler`), making it trivial to swap implementations or mock in tests. The API handler tests, for example, use an in-memory mock store with zero external dependencies.

**Why a custom Prometheus registry?**  
Using `prometheus.NewRegistry()` instead of the global default avoids polluting metrics with Go runtime collectors you might not want, and makes the metrics package fully testable.

---

## License

MIT
