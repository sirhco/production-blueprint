# System Architecture

## 1. Purpose & Design Invariants

`production-blueprint` implements an **Idempotent Webhook & Event Ingestion Engine** wrapped in a polyglot engineering-to-operations template. An unfamiliar SRE or engineering team taking ownership after vendor handoff must be able to reason about failure modes without inspecting internal source code line-by-line.

### Non-Negotiable Runtime Invariants

1. **Authenticate before parsing:** Inbound requests on `POST /v1/webhooks/events` pass raw-body HMAC-SHA256 verification and replay-window timestamp validation (`abs(now - ts) <= 300s`) before JSON unmarshalling or state writes.
2. **At-most-once execution per `Idempotency-Key`:** Duplicate deliveries with an identical SHA-256 `payload_hash` return `200 OK` (`deduplicated: true`) without re-enqueuing. Reusing a key with a divergent payload returns `409 Conflict`.
3. **Bounded memory & explicit backpressure:** The worker pool uses a fixed-capacity channel (`WEBHOOK_QUEUE_CAPACITY`). When saturated, ingress immediately sheds load with `503 Service Unavailable` so upstream senders apply backoff instead of causing OOM kills.
4. **Deterministic state machine:** Events follow strict transitions (`Received -> Processing -> Succeeded | DeadLettered`, and `DeadLettered -> Received` exclusively via `POST /v1/dlq/{idempotency_key}/replay`). See `docs/adr/0001-idempotency-model.md`.
5. **Graceful termination:** On `SIGTERM` or `SIGINT`, `/readyz` flips to `503 Service Unavailable`, HTTP ingress stops accepting new connections, and in-flight workers drain up to `SHUTDOWN_TIMEOUT_SECONDS` before OTLP trace flush and exit.
6. **Zero local/CI drift:** Local developers and `azure-pipelines.yml` invoke the exact same `Taskfile.yml` targets across every language stack.

## 2. Component Topology

```text
Upstream Webhook Sender
        │  HTTPS POST /v1/webhooks/events
        │  (X-Webhook-Signature, X-Webhook-Timestamp, Idempotency-Key, traceparent)
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│ HTTP API Layer (httpapi)                                             │
│  ├─ W3C traceparent extraction / generation                          │
│  ├─ Constant-time HMAC-SHA256 Verifier (primary + secondary secret)  │
│  ├─ Replay window check (±WEBHOOK_REPLAY_WINDOW_SECONDS)             │
│  └─ JSON validation (1 MiB ceiling)                                  │
└───────────────┬──────────────────────────────────┬───────────────────┘
                │ RegisterOrGet(key, payload_hash) │ Enqueue(key, trace)
                ▼                                  ▼
┌──────────────────────────────┐    ┌──────────────────────────────────┐
│ Idempotency Store            │    │ Bounded Worker Pool              │
│  Received ──► Processing     │◄───│  Fixed N workers + FIFO channel  │
│  Processing ─► Succeeded     │    │  Truncated exp backoff + jitter  │
│  Processing ─► DeadLettered  │    │  DLQ replay via POST /v1/dlq/... │
└──────────────────────────────┘    └──────────────┬───────────────────┘
                                                   │
         ┌─────────────────────────────────────────┼───────────────────┐
         ▼                                         ▼                   ▼
   stdout JSON logs                         GET /metrics        OTLP/HTTP :4318
 (trace_id, event_id,                      (Prometheus)        (OTel Collector ->
   idempotency_key)                                                  Jaeger)
```

## 3. Polyglot Operational Contract

Every directory under `stacks/<lang>/` implements the identical 10-target `Taskfile.stack.yml` contract:

- `setup`, `fmt`, `lint`, `test:unit`, `test:integration`, `test:race`, `fuzz`, `sec`, `build`, `ci`

| Stack | Role | Runtime Floor | Primary Verification |
|---|---|---|---|
| `stacks/go/` | Primary reference engine | Go 1.26+ | `go vet`, `go test -race`, native `go test -fuzz`, `govulncheck` |
| `stacks/rust/` | Primary reference engine | Rust 2024 | `cargo clippy -D warnings`, `cargo test`, `fuzz/` seeds, `cargo-audit` |
| `stacks/dotnet/` | Polyglot overlay | .NET 10 / C# | `dotnet format`, `dotnet test`, NuGet vulnerability scan |
| `stacks/python/` | Polyglot overlay | Python 3.13+ | `compileall`/`ruff`, `unittest`, fuzz corpus check |
| `stacks/typescript/` | Polyglot overlay | Node 24+ / TS | `node --check`/`tsc`, `node --test`, fuzz corpus check |

Use `task init-stack -- <lang>` to promote one stack to the repository root and remove unused stacks when spinning up a dedicated production service repository.

## 4. Build Provenance & Observability

- Every release binary embeds `GIT_SHA` and `BUILD_ID` (from Azure Pipelines `Build.SourceVersion` and `Build.BuildId`) and surfaces them on `GET /healthz` and in every JSON log line.
- Local full-stack observability runs via `docker compose -f ops/docker-compose.yml up --build`, wiring the service to OpenTelemetry Collector (`ops/otel-collector-config.yaml`), Prometheus (`ops/prometheus.yml` + `ops/alerts.yaml`), and Jaeger (`http://localhost:16686`).
