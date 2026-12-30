"""Prometheus metrics for Leviathan V2 Control Plane and Worker Fleet."""

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

RUNS_TOTAL = Counter(
    "leviathan_workflow_runs_total",
    "Total workflow runs by final status",
    ["status"],
)

TASKS_PROCESSED_TOTAL = Counter(
    "leviathan_tasks_processed_total",
    "Tasks processed by status, model tier, and cache hit",
    ["status", "tier", "cache_hit"],
)

FINOPS_COST_USD_TOTAL = Counter(
    "leviathan_finops_cost_usd_total",
    "Cumulative LLM cloud spend recorded in USD",
    ["tier"],
)

FINOPS_BUDGET_HALTS_TOTAL = Counter(
    "leviathan_finops_budget_halts_total",
    "Workflow runs halted by the FinOps hard-budget circuit breaker",
)

DLQ_REDRIVES_TOTAL = Counter(
    "leviathan_dlq_redrives_total",
    "Messages redriven from SQS Dead-Letter Queue back to Task Queue",
)

ORCHESTRATOR_RECOVERIES_TOTAL = Counter(
    "leviathan_orchestrator_crash_recoveries_total",
    "In-flight DAG runs recovered from PostgreSQL event log on orchestrator startup",
)

WORKER_TASK_LATENCY_SECONDS = Histogram(
    "leviathan_worker_task_latency_seconds",
    "Worker end-to-end task execution latency",
    ["tier", "cache_hit"],
    buckets=(0.005, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0),
)


def render_metrics() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST
