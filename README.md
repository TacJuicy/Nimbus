# Nimbus

Nimbus is a distributed task orchestrator for bounded computational workloads. Users submit jobs through a REST API or a dashboard. The control plane schedules work against registered capacity, and independent Go workers execute it with bounded concurrency. PostgreSQL stores the authoritative task state and result.

## Problem and design

A synchronous API ties computational work to a request and a single server. Nimbus accepts work durably, schedules eligible tasks by priority and age, and distributes execution through JetStream. Workers hold time-limited execution leases. The scheduler can retry jobs after timeouts or worker loss, and stale workers cannot commit results for superseded attempts.

- **Backend.** Go, Gin, pgx, gRPC/Protocol Buffers, and WebSockets.
- **State and transport.** PostgreSQL, NATS JetStream, and Redis.
- **Dashboard.** Next.js, TypeScript, Tailwind CSS, and Recharts.
- **Operations.** Docker Compose, Kubernetes, Terraform on AWS, GitHub Actions, Prometheus, and Grafana.

## Architecture

```mermaid
flowchart LR
    U[Browser or REST client] --> G[Gin gateway]
    G --> P[(PostgreSQL)]
    G --> R[(Redis)]
    S[Scheduler and outbox relay] --> P
    S --> N[(NATS JetStream)]
    N --> W[Go worker replicas]
    W --> P
    W -->|gRPC heartbeat and results| H[Registry]
    H --> P
    N --> E[Notification service]
    E -->|Core NATS live events| G
    G -->|WebSocket| U
    A[Custom autoscaler] --> P
    A -->|Replica control| W
    M[Prometheus] --> G
    F[Grafana] --> M
```

```mermaid
sequenceDiagram
    participant Client
    participant Gateway
    participant Database as PostgreSQL
    participant Scheduler
    participant Broker as JetStream
    participant Worker
    participant Registry
    Client->>Gateway: POST task with idempotency key
    Gateway->>Database: Commit task, history, and outbox event
    Gateway-->>Client: 201 Created
    Scheduler->>Database: Reserve capacity and queue task in one transaction
    Scheduler->>Broker: Publish job from committed outbox
    Broker-->>Worker: Deliver job to durable pull consumer
    Worker->>Database: Claim task with attempt ID and expiring lease
    Worker->>Registry: Report progress and result
    Registry->>Database: Persist result for current attempt
    Worker->>Broker: DoubleAck after durable processing
    Note over Gateway,Client: Live notifications prompt REST reconciliation
```

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> QUEUED
    PENDING --> CANCELLED
    QUEUED --> RUNNING
    QUEUED --> CANCELLED
    RUNNING --> COMPLETED
    RUNNING --> FAILED
    RUNNING --> RETRYING
    RUNNING --> CANCELLED
    RETRYING --> QUEUED
    RETRYING --> CANCELLED
    FAILED --> RETRYING: manual retry
```

```mermaid
erDiagram
    USERS ||--o{ TASKS : submits
    WORKERS o|--o{ TASKS : holds
    TASKS ||--o{ TASK_ATTEMPTS : runs
    WORKERS ||--o{ TASK_ATTEMPTS : executes
    TASKS ||--o{ TASK_EVENTS : records
    OUTBOX_EVENTS {
        bigint id PK
        text subject
        jsonb payload
        timestamptz published_at
    }
    SCALING_EVENTS {
        bigint id PK
        integer previous_replicas
        integer desired_replicas
        timestamptz created_at
    }
```

## Run locally

Install Docker with the Compose plugin. On Windows, start Docker Desktop in Linux container mode.

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps
```

| Service | Local address |
| --- | --- |
| Dashboard | http://localhost:3000 |
| REST API | http://localhost:8080/api/v1 |
| OpenAPI | http://localhost:8080/openapi.json |
| Readiness | http://localhost:8080/readyz |
| Gateway metrics | http://localhost:8080/metrics |
| Prometheus | http://localhost:9091 |
| Grafana | http://localhost:3001 |

Register and sign in through the dashboard. Submit a `simulation` task with `{"seconds":10}` and a timeout of at least 15 seconds to observe progress. Grafana signs in as `admin` with the password from `.env`. Open **Nimbus / Nimbus operations**.

Inspect logs with `docker compose logs -f gateway scheduler registry worker notification`. Stop with `docker compose down`. Add `-v` only to deliberately delete persistent local data.

### Optional Docker autoscaling

The default Compose autoscaler runs with scaling disabled. Run the Docker adapter as a trusted host process in a separate terminal. The optional override exposes PostgreSQL on the host loopback and the autoscaler invokes fixed Docker Compose commands for the `worker` service.

```powershell
docker compose -f docker-compose.yml -f deployments/docker/scaling.yml up -d
$env:DATABASE_URL='postgres://nimbus:nimbus-local-postgres@127.0.0.1:55432/nimbus?sslmode=disable'
$env:SCALING_MODE='docker'
go run ./cmd/autoscaler
```

```bash
docker compose -f docker-compose.yml -f deployments/docker/scaling.yml up -d
export DATABASE_URL='postgres://nimbus:nimbus-local-postgres@127.0.0.1:55432/nimbus?sslmode=disable'
export SCALING_MODE=docker
go run ./cmd/autoscaler
```

Use your configured database password in the URL. Export overrides for `MIN_WORKERS`, `MAX_WORKERS`, `WORKER_SLOTS`, `TARGET_BACKLOG`, `HIGH_CPU_PERCENT`, and `SCALING_COOLDOWN_SECONDS` to tune the host controller. Keep gateway and controller settings aligned to display the effective policy in the dashboard. Scaling is disabled by stopping that host process.

## API and workloads

Requests use `Authorization: Bearer <token>` or the HTTP-only browser cookie. Task identifiers are scoped to the owner. Use `Idempotency-Key` on submissions and replay the same body with the same key after an ambiguous response. Lists accept `limit` and `offset`. The task list also accepts `status` and `q`.

| Type | Example input |
| --- | --- |
| `prime` | `{"n":10000}` |
| `fibonacci` | `{"n":100}` |
| `matrix` | `{"a":[[1,2]],"b":[[3],[4]]}` |
| `sha256` | `{"text":"Nimbus"}` |
| `json` | `{"data":{"source":"nimbus"}}` |
| `simulation` | `{"seconds":10}` |
| `resize` | `{"image":"<base64 PNG or JPEG>","width":128,"height":128}` |

A submission includes `name`, `type`, `input` and `timeout_seconds`. Optional fields include `max_retries`, `delay_seconds`, and numeric `priority` from 0 (LOW) to 3 (CRITICAL). The resize executor uses only bounded inline images and returns base64 PNG.

Import [OpenAPI](api/openapi/openapi.json) into Swagger UI or another OpenAPI client. The registry protocol and generated stubs are under [api/proto](api/proto). Install `protoc` 33.1, `protoc-gen-go` v1.36.10 and `protoc-gen-go-grpc` v1.5.1, then run `make proto`. On Windows, run the command printed by `make -n proto` once the tools are on `PATH`.

## Tests and benchmarks

Use Go 1.26.11 or newer within the 1.26 patch line and Node.js 24. On Linux: `make test vet race`. For databases and real messaging in tests: `make integration`. The integration suite creates a schema per test and creates and deletes fixed JetStream streams. Give it a dedicated NATS server.

```powershell
docker compose -f deployments/docker/test.yml up -d --wait
$env:NIMBUS_TEST_DATABASE_URL='postgres://nimbus:test-only@127.0.0.1:55433/postgres?sslmode=disable'
$env:NIMBUS_TEST_NATS_URL='nats://127.0.0.1:54222'
$env:NIMBUS_TEST_REDIS_URL='redis://127.0.0.1:56379/1'
go test -count=1 -v ./tests
docker compose -f deployments/docker/test.yml down
```

For the race detector on Windows, install a compatible MinGW-w64 C compiler and set `CGO_ENABLED=1`. Use `npm ci`, `npm run lint`, and `npm run build` in `frontend/`. See [benchmarks and results](docs/BENCHMARKS.md) for measurements, commands, and the native crash and scaling test.

## Deployment

[Deployment instructions](docs/DEPLOYMENT.md) cover Minikube, a single EC2 Compose host, and a multi-node EC2 k3s cluster. [Security](docs/SECURITY.md) describes trust boundaries and deployment controls. [Design notes](docs/DESIGN.md) explain the reliability mechanisms and operational trade-offs.

## Repository layout

```text
api/                         OpenAPI and generated registry protocol
benchmarks/load/              Concurrent API load generator
cmd/                         Gateway, scheduler, registry, worker, autoscaler, notification
deployments/docker/          Backend image, edge proxy, scaling override and test stack
deployments/grafana/         Datasource and dashboard provisioning
deployments/kubernetes/      Manifests and Kustomize configuration
deployments/prometheus/      Scrape configuration
docs/                        Design, security, deployment and benchmark reports
frontend/                    Next.js dashboard
infrastructure/terraform/    EC2, networking and IAM configuration
internal/                    Service implementations and orchestration logic
migrations/                  Versioned PostgreSQL schema
scripts/                     Windows native benchmark harness
tests/                       Distributed integration and process-recovery tests
.github/workflows/           CI builds, analysis, tests and scanning
```

## Current limits and follow-up work

The sample deployments use single-instance PostgreSQL, Redis and NATS. On Kubernetes, dependent services may restart while their backing services initialize. Throughput depends on PostgreSQL write capacity and the outbox relay. The dashboard retains its live chart samples in the browser session, while Grafana retains history according to Prometheus storage. Future work includes clustered backing services, task/event archival, readiness for every loop-based service, and deployment tests that exercise node failure and image upgrades.
