# Project Leviathan V2

**Durable Multi-Agent DAG Workflow Orchestrator with Crash-Resume Event Sourcing, 2-Tier FinOps Model Routing, Redis Step Caching, Human-in-the-Loop (HITL) Approval Gates, and AWS SQS Dead-Letter Queues**

Leviathan V2 is a production-grade distributed execution engine for multi-agent LLM workflows. Instead of running brittle in-memory Python scripts that lose progress on crash or silently burn token budgets, Leviathan separates an **event-sourced FastAPI Control Plane** (PostgreSQL 16 + SSE streaming) from horizontally scalable **stateless SQS Worker pods** (LocalStack AWS SQS + Redis Step Cache + 2-Tier Vertex AI / Gemini Model Router).

![Leviathan V2 Control Plane Swagger UI](docs/swagger-ui.png)

---

## Architecture

```mermaid
flowchart LR
    Client["Client / CI / Reviewer"] -->|POST /runs, GET /events SSE, POST /approve| API["FastAPI Control Plane :8080<br/>Durable DAG Orchestrator"]
    API <-->|Append-Only Event Log<br/>workflow_runs · task_states · workflow_events| PG[("PostgreSQL 16<br/>StatefulSet")]
    API -->|Enqueue Ready Tasks| SQS_T[["AWS SQS Task Queue<br/>(LocalStack)"]]
    SQS_T -->|RedrivePolicy<br/>maxReceiveCount=3| DLQ[["AWS SQS Dead-Letter Queue"]]
    API -->|Inspect / Replay| DLQ

    SQS_T -->|Long-Poll + Visibility Heartbeat| W1["SQS Worker Pod 1..N<br/>(K8s HPA 2→8)"]
    W1 <-->|SHA-256 Step Cache| Redis[("Redis 7")]
    W1 -->|Tier 1 Fast → Tier 2 Strong<br/>Pydantic V2 Schema Gate| LLM["Vertex AI Gemini<br/>(gemini-3.5-flash-lite → gemini-2.5-flash)<br/>or Deterministic Mock"]
    W1 -->|Terminal Result + Usage| SQS_R[["AWS SQS Response Queue"]]
    SQS_R -->|Advance DAG / Check Budget| API
    API -->|/metrics| Prom["Prometheus Scrape"]
```

### Core Engineering Capabilities
- **Durable Event-Sourced Execution & Crash-Resume (`src/leviathan/storage/`, `src/leviathan/engine/orchestrator.py`):**
  - Persists every run, task state transition, and append-only audit event (`RUN_CREATED`, `TASK_DISPATCHED`, `TASK_COMPLETED`, `TASK_SKIPPED`, `TASK_WAITING_APPROVAL`, `TASK_APPROVED`, `BUDGET_HALTED`, `ORCHESTRATOR_RECOVERED`) in PostgreSQL 16.
  - On startup after a `SIGKILL` crash, `recover_inflight_runs()` inspects PostgreSQL state, re-hydrates `IN_PROGRESS` runs, skips already-`COMPLETED` tasks (zero duplicate LLM spend), and re-dispatches ready frontier nodes cleanly.
- **Static DAG & Schema Validation (`src/leviathan/engine/validator.py`):**
  - Validates acyclic topology via **Kahn's Topological Sort in $O(V + E)$**, cross-checks `{upstream.field}` template bindings against declared Pydantic V2 output schemas, and validates safe conditional expressions before a single token is spent.
- **Conditional Branching & Human-in-the-Loop (HITL) Gates (`src/leviathan/api/app.py`):**
  - Tasks declare `condition` expressions (e.g., `risk_audit.risk_level == 'HIGH'`); unmet branches transition cleanly to `SKIPPED` without cascading failures.
  - Tasks with `requires_approval: true` pause in `WAITING_APPROVAL` until an operator hits `POST /runs/{run_id}/tasks/{task_id}/approve` or `/reject` (with optional reviewer note).
- **2-Tier FinOps Model Router & Hard-Budget Circuit Breaker (`src/leviathan/worker/router.py`):**
  - Routes tasks to the fast tier (`gemini-3.5-flash-lite`) first, validates output against strict Pydantic V2 schemas, retries with validator error feedback, and automatically escalates to the strong tier (`gemini-2.5-flash`) if schema compliance fails.
  - Accumulates **cumulative spend across all retry & escalation attempts** (and explicitly marks `usage.status = "UNKNOWN"` if provider token telemetry is absent rather than fabricating `$0`).
  - If cumulative run spend exceeds `max_budget_usd`, the orchestrator trips `BUDGET_HALTED` and runs a BFS cascade marking all downstream pending nodes `BUDGET_HALTED` without ever enqueuing them.
- **Deterministic Redis Step Cache (`src/leviathan/worker/cache.py`):**
  - Content-addressed `SHA-256(prompt, output_schema, preferred_tier)` cache returns instant `$0.00` replays on identical DAG sub-steps.
- **Strict Queue Semantics, Visibility Heartbeats & SQS DLQ Redrive (`src/leviathan/broker/sqs.py`, `src/leviathan/worker/runner.py`):**
  - Background `ChangeMessageVisibility` heartbeats extend message leases during long LLM calls.
  - Malformed/poison messages are never deleted from SQS so `RedrivePolicy` (`maxReceiveCount`) quarantines them in the Dead-Letter Queue (`GET /dlq`, `POST /dlq/redrive`). Terminal `COMPLETED` / `FAILED` results are published to the Response Queue and deleted cleanly.
- **Cloud-Native Packaging, IaC & Observability (`Dockerfile`, `infrastructure/main.tf`, `k8s/`):**
  - Non-root multi-stage `python:3.12-slim` image (`uid=10001(appuser)`), Terraform SQS + DLQ `RedrivePolicy` IaC, Prometheus `/metrics`, and full Kustomize Kubernetes manifests (`StatefulSet`, `Deployments`, `Services`, `HPA`).

---

## Empirical Verification & Chaos Benchmarks

All measurements below were captured live against the 6-container Docker Compose cluster (`postgres`, `redis`, `localstack`, `orchestrator :8080`, `worker-1`, `worker-2`) and live local Kubernetes (`v1.36.1`) via [`benchmarks/bench_chaos_and_finops.py`](benchmarks/bench_chaos_and_finops.py) and `pytest`.

| Verification Dimension | Empirical Result |
|---|---|
| **Automated Test Suite (`pytest -v`)** | **11/11 passed in 13.00s, 0 warnings** (Kahn $O(V+E)$ cycle/template/condition validation, 2-tier escalation & cumulative FinOps, honest `UNKNOWN` usage telemetry, Redis step cache isolation, live Postgres crash-resume zero-duplicate-spend, HITL approval & conditional `SKIPPED` branching, hard-budget BFS cascade, live LocalStack SQS poison-message DLQ + API redrive) |
| **Cold Run vs. Warm Redis Step Cache (4-task DAG)** | Cold: **`1127.4 ms`**, `$0.001995` (`1,240` tokens, Fast → Strong escalation across 3 attempts verified) → Warm: **`286.9 ms`** (**3.93× faster**), `$0.000000` (**4/4 cache hits, 100.0% LLM cost reduction**) |
| **Live Docker `SIGKILL` Orchestrator Crash-Resume** | Killed `leviathan-orchestrator-1` via `docker kill -s SIGKILL` mid-DAG, restarted container → recovered from PostgreSQL event log (`8` durable events) and finished **3/3 tasks (`COMPLETED`) in `2.81 s`** (`leviathan_orchestrator_crash_recoveries_total = 1`) |
| **FinOps Hard-Budget Circuit Breaker** | Run cap `$0.05`; upstream task spent `$0.325` → run immediately transitioned to `BUDGET_HALTED`, downstream task cascaded to `BUDGET_HALTED` without dispatch (`leviathan_finops_budget_halts_total = 1`) |
| **Live Google Cloud Vertex AI (ADC `gemini-3.5-flash-lite`)** | Verified live Pydantic V2 `TechSummary` generation (`3672.6 ms`, `163` prompt + `135` output = `298` tokens, `$0.000386`, `service_name: "Amazon SQS Dead-Letter Queues and Redrive Policy"`) |
| **Container Image Rootfs Audit (`leviathan:v2`)** | Non-root `uid=10001(appuser)`, only `pyproject.toml` + `src/` in `/app`, **0 secret/key/state files** |
| **Live Kubernetes Rollout (`v1.36.1`)** | All 6 pods (`leviathan-postgres-0` StatefulSet + Bound `1Gi` PVC, `redis`, `localstack`, `orchestrator`, 2× `worker` + HPA `2→8`) Running/Ready; in-cluster `/ready` returned `{"status":"ready","postgres":"ok","redis":"ok","sqs":"ok"}` |

---

## Quick Start

### 1. Run the 6-Container Stack (Docker Compose)

```bash
cp .env.example .env
docker compose up -d --build
```

Verify readiness and explore the live Swagger UI:
- **Swagger UI:** `http://localhost:8080/docs`
- **Readiness Probe:** `curl http://localhost:8080/ready`
- **Prometheus Metrics:** `curl http://localhost:8080/metrics`

Submit the sample conditional + HITL workflow (`workflow.json`):
```bash
curl -s -X POST http://localhost:8080/runs \
  -H "Content-Type: application/json" \
  -d @workflow.json | jq .
```

### 2. Enable Live Google Cloud Vertex AI (Optional)
Default `LLM_PROVIDER=mock` runs with zero API cost using deterministic Pydantic V2 mocks. To route workers through Google Cloud Vertex AI using Application Default Credentials:
```bash
gcloud auth application-default login
# Set LLM_PROVIDER=vertex and VERTEX_PROJECT_ID=<your-project> in .env
```

### 3. Run Tests & Chaos Benchmarks

```bash
# Stop compose app containers while pytest uses the live infra containers (postgres/redis/localstack)
docker compose stop orchestrator worker-1 worker-2
PYTHONPATH=src venv/bin/pytest -v

# Restart full cluster and execute empirical chaos + FinOps + Vertex AI benchmark suite
docker compose start orchestrator worker-1 worker-2
PYTHONPATH=src venv/bin/python benchmarks/bench_chaos_and_finops.py
```

### 4. Deploy to Kubernetes (Kustomize)

```bash
kubectl create namespace leviathan
kubectl -n leviathan create secret generic leviathan-secrets \
  --from-literal=POSTGRES_PASSWORD=postgres \
  --from-literal=DATABASE_URL=postgresql://postgres:postgres@leviathan-postgres:5432/leviathan
kubectl apply -k k8s/
kubectl -n leviathan get pods,svc,pvc,hpa
```

### 5. Provision SQS + DLQ via Terraform (LocalStack)

```bash
cd infrastructure
terraform init -backend=false
terraform validate
```

---

## Repository Structure

```text
Leviathan/
├── src/leviathan/
│   ├── api/app.py              # FastAPI Control Plane (/runs, SSE /events, HITL, /dlq, /metrics)
│   ├── broker/sqs.py           # Async aioboto3 SQS + RedrivePolicy DLQ + redrive helpers
│   ├── engine/
│   │   ├── validator.py        # Kahn O(V+E) cycle check + template/schema/condition validator
│   │   └── orchestrator.py     # Durable event-sourced DAG engine, crash-resume, HITL, FinOps breaker
│   ├── storage/
│   │   ├── schema.sql          # PostgreSQL 16 schema (workflow_runs, task_states, workflow_events)
│   │   └── store.py            # Asyncpg EventStore
│   ├── worker/
│   │   ├── cache.py            # Redis SHA-256 deterministic step cache
│   │   ├── router.py           # 2-Tier Fast→Strong model router + cumulative FinOps accounting
│   │   └── runner.py           # Standalone SQS worker with visibility heartbeat + strict queue semantics
│   ├── observability/metrics.py # Prometheus counters & latency histograms
│   ├── config.py               # Pydantic-settings configuration
│   └── schemas.py              # Strict Pydantic V2 output schemas & API models
├── benchmarks/                 # Live Docker SIGKILL chaos, cache, FinOps & Vertex AI benchmark suite
├── infrastructure/main.tf      # Terraform AWS SQS + DLQ RedrivePolicy IaC
├── k8s/                        # Kustomize Kubernetes manifests (StatefulSet, Deployments, HPA)
├── tests/                      # 11 unit + live Postgres/Redis/LocalStack integration tests
├── docs/swagger-ui.png         # Live Control Plane Swagger UI capture
├── Dockerfile                  # Non-root multi-stage python:3.12-slim container
├── docker-compose.yml          # 6-container local distributed stack
├── workflow.json               # Example conditional + HITL multi-agent DAG
└── INTERVIEW_QA.md             # 60-second system design & interview deep-dive notes
```

---

## Deep-Dive Design Notes
See [INTERVIEW_QA.md](INTERVIEW_QA.md) for concise engineering answers on event-sourced crash-resume, SQS visibility heartbeats vs. poison-message DLQ semantics, 2-tier FinOps escalation accounting, and horizontal worker autoscaling.
