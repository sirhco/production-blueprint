# production-blueprint

Vendor-grade Azure DevOps repository template establishing an engineering-to-operations handoff standard. Designed so an unfamiliar engineering or SRE team can clone the repository, verify invariants, deploy through Azure DevOps, and operate the service at 2:00 AM with zero tribal knowledge.

## Repository Architecture

| Path | Responsibility |
|---|---|
| `Taskfile.yml` | Uniform operational interface (`setup`, `fmt`, `lint`, `test:unit`, `test:integration`, `test:race`, `fuzz`, `sec`, `build`, `ci`, `verify-handoff`, `init-stack`) |
| `api/openapi.yaml` | Versioned OpenAPI 3.1 HTTP/JSON contract for the Webhook & Event Ingestion Engine |
| `stacks/go/` | Primary reference engine (Go 1.26+, zero third-party runtime dependencies) |
| `stacks/rust/` | Primary reference engine (Rust 2024, Axum + Tokio) |
| `stacks/dotnet/` | Polyglot stack overlay (.NET 10 / C#) implementing identical `Taskfile.stack.yml` contract |
| `stacks/python/` | Polyglot stack overlay (Python 3.13+) implementing identical `Taskfile.stack.yml` contract |
| `stacks/typescript/` | Polyglot stack overlay (TypeScript / Node 24+) implementing identical `Taskfile.stack.yml` contract |
| `azure-pipelines.yml` | 4-stage Azure Pipelines workflow calling `Taskfile.yml` directly (zero local/CI drift) |
| `.azuredevops/` | PR review checklist and declarative `main` branch policy configuration |
| `docs/` | Architecture, data contracts, ADR-0001, symptom-driven Day-2 runbooks, and formal handoff acceptance checklist |
| `ops/` | Prometheus alerting rules (linked to `docs/RUNBOOK.md`), Grafana dashboard JSON, and local Docker Compose observability stack |
| `scripts/` | `verify-handoff.sh`, `init-stack.sh`, and `apply-azdo-policies.sh` |

## Quick Start

```bash
# 1. Verify handoff completeness (docs, anchors, fuzz seeds, Taskfile contracts, zero placeholders)
task verify-handoff

# 2. Run the full local CI suite on the default Go primary stack
task ci

# 3. Run CI against another stack before promoting
STACK=rust task ci
STACK=python task ci
STACK=typescript task ci

# 4. Run the local observability stack (webhook-ingestor + OTel Collector + Prometheus + Jaeger)
docker compose -f ops/docker-compose.yml up --build
```

## Promoting a Single Stack (`init-stack`)

When instantiating a production service from this template, promote your chosen language stack to the repository root and remove unused overlays cleanly:

```bash
task init-stack -- go
# Supported stacks: go | rust | dotnet | python | typescript
```

## Day-2 Operations & Handoff Gates

- Architecture & invariants: `docs/ARCHITECTURE.md`
- Canonical wire & telemetry contracts: `docs/DATA_CONTRACTS.md`
- Incident playbooks: `docs/RUNBOOK.md`
- Transfer acceptance checklist: `docs/HANDOFF_ACCEPTANCE.md`
- Pre-transfer strict gate (verifies every acceptance checkbox is signed off):

```bash
./scripts/verify-handoff.sh --strict
```
