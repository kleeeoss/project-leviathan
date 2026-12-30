# Project Leviathan V2 — Engineering Interview & Whiteboard Q&A

Concise, empirically grounded answers for systems design and AI infrastructure interviews covering **Project Leviathan V2**.

---

### 1. Give me the 60-second pitch on Leviathan V2.
Leviathan V2 is a **durable multi-agent DAG workflow orchestrator** modeled after Temporal/Airflow for LLM workloads. Clients submit a JSON DAG to a **FastAPI Control Plane** backed by a **PostgreSQL 16 append-only event log**. The orchestrator validates the graph in $O(V + E)$ using Kahn's algorithm, checks template bindings and conditional branches, and dispatches ready frontier nodes to **AWS SQS (LocalStack)**. Stateless containerized **worker pods** pull tasks with visibility-timeout heartbeats, check a **Redis SHA-256 Step Cache**, and run a **2-tier model router** (fast `gemini-3.5-flash-lite` escalating to strong `gemini-2.5-flash` on Pydantic V2 schema validation failures). If the orchestrator dies from `SIGKILL` mid-DAG, it resumes from PostgreSQL with zero duplicate LLM spend — verified empirically in `2.81 s`.

---

### 2. How does crash-resume work without paying twice for already-completed LLM steps?
Every state transition is persisted synchronously in PostgreSQL (`workflow_runs`, `task_states`, and the append-only `workflow_events` table) **before** dispatching downstream SQS messages. When the orchestrator boots after a crash, `recover_inflight_runs()` queries all `IN_PROGRESS` runs:
- Tasks already marked `COMPLETED`, `SKIPPED`, or `FAILED` are never re-dispatched.
- Ready `PENDING` tasks whose upstream dependencies are already satisfied are enqueued immediately.
- Even if an in-flight worker completes a task while the orchestrator is dead, the worker's output sits safely in the **SQS Response Queue** until the revived orchestrator consumes it, and identical re-runs also hit the **Redis SHA-256 Step Cache** (`$0.00` cost, `3.93×` faster).

---

### 3. Why separate transient/poison SQS errors from terminal task failures?
Queue semantics matter enormously in distributed systems:
- **Malformed/poison payloads or transient infrastructure crashes:** The worker intentionally **does not delete** the message from the SQS Task Queue. Once `VisibilityTimeout` expires across `maxReceiveCount` deliveries, SQS's `RedrivePolicy` automatically isolates the poison message into the **Dead-Letter Queue (`leviathan-prod-task-dlq`)**, preventing infinite crash loops while preserving the payload for inspection (`GET /dlq`) and controlled replay (`POST /dlq/redrive`).
- **Terminal task outcomes (`COMPLETED` or exhausted `FAILED`):** The worker publishes the structured result + cumulative FinOps metadata to the **SQS Response Queue** and immediately deletes the Task Queue message so it is never redelivered.

---

### 4. What happens if an LLM call takes longer than the SQS `VisibilityTimeout`?
Each worker spawns a lightweight background `_heartbeat_loop` task per active message that calls `sqs.change_message_visibility()` every `worker_heartbeat_interval_sec` (`8s` vs `20s` timeout) until the LLM call finishes, then cancels the heartbeat in a `finally` block. That guarantees another worker won't steal a legitimately running long-context inference task, while a genuinely crashed worker releases the lease automatically within 20 seconds.

---

### 5. How does the 2-Tier FinOps Router & Hard-Budget Circuit Breaker prevent runaway LLM bills?
Three layers of defense:
1. **Redis SHA-256 Step Cache:** Identical `(prompt, output_schema, preferred_tier)` executions return cached JSON in `286.9 ms` end-to-end vs `1127.4 ms` cold (**100% LLM cost reduction**).
2. **Tiered Escalation with Honest Cumulative Accounting:** Tasks start on the cheap fast model (`gemini-3.5-flash-lite`). If Pydantic V2 validation fails, the router feeds the exact validation error back into a retry prompt and escalates to the strong model (`gemini-2.5-flash`) on final fallback. Crucially, token and dollar spend are **summed across every failed attempt + escalation**, and if a provider omits token metadata we record `usage.status = "UNKNOWN"` rather than falsely logging `$0.00`.
3. **Hard-Budget Circuit Breaker (`max_budget_usd`):** Before dispatching downstream nodes, the orchestrator checks cumulative run spend in PostgreSQL. Crossing the cap flips the run to `BUDGET_HALTED` and runs a **BFS cascade** marking all downstream `PENDING` tasks `BUDGET_HALTED` so they are never enqueued.

---

### 6. How do conditional branches and Human-in-the-Loop (HITL) approval gates interact with the DAG?
- **Conditional Branching:** Before dispatching a node whose dependencies finished, the orchestrator evaluates its safe AST/regex `condition` (e.g., `risk_audit.risk_level == 'HIGH'`). If false, the task transitions to `SKIPPED` (rather than `FAILED`) and downstream nodes that depend only on non-failed paths can evaluate cleanly.
- **HITL Gates:** If a task declares `requires_approval: true`, the orchestrator pauses it in `WAITING_APPROVAL`, emits an SSE event on `GET /runs/{run_id}/events`, and halts dispatch until a human calls `POST /runs/{run_id}/tasks/{task_id}/approve` (resuming SQS dispatch) or `/reject` (triggering a BFS `CANCELLED` cascade on downstream dependents).

---

### 7. Why use Kubernetes `StatefulSet` for Postgres and `Deployment` + `HPA` for Workers?
- **PostgreSQL** holds the durable event-sourced ledger and requires stable network identity and persistent storage (`volumeClaimTemplates` with `1Gi` Bound PVC), so it runs as a `StatefulSet`.
- **SQS Workers** are 100% stateless consumers of the SQS Task Queue, so they run as a `Deployment` behind a `HorizontalPodAutoscaler` (`minReplicas: 2, maxReplicas: 8`, 60% CPU target — or KEDA on SQS `ApproximateNumberOfMessagesVisible` in production AWS EKS).
- **Security hardening:** The container image is a lean multi-stage `python:3.12-slim` build running as non-root `uid=10001(appuser)` with zero secrets or Terraform state baked into the image layers.
