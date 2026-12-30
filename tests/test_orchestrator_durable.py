"""Live integration & chaos tests against PostgreSQL 16 + Redis 7 + LocalStack SQS."""

from __future__ import annotations

import os
import socket

import asyncpg
import pytest
import pytest_asyncio
from redis.asyncio import Redis

from leviathan.broker.sqs import SQSBroker
from leviathan.config import Settings
from leviathan.engine.orchestrator import DurableDAGOrchestrator
from leviathan.schemas import ConditionSpec, RunStatus, TaskSpec, TaskStatus, WorkflowSubmitRequest
from leviathan.storage.store import EventStore
from leviathan.worker.cache import StepCache
from leviathan.worker.router import DeterministicMockBackend, TwoTierModelRouter
from leviathan.worker.runner import SQSWorker

PG_HOST = os.getenv("TEST_PG_HOST", "127.0.0.1")
PG_PORT = int(os.getenv("TEST_PG_PORT", "5434"))
REDIS_HOST = os.getenv("TEST_REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("TEST_REDIS_PORT", "6381"))
LS_HOST = os.getenv("TEST_LS_HOST", "127.0.0.1")
LS_PORT = int(os.getenv("TEST_LS_PORT", "4566"))

DB_DSN = f"postgresql://postgres:postgres@{PG_HOST}:{PG_PORT}/leviathan"
REDIS_URL = f"redis://{REDIS_HOST}:{REDIS_PORT}/0"
LS_URL = f"http://{LS_HOST}:{LS_PORT}"


def _tcp_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


INFRA_OK = _tcp_open(PG_HOST, PG_PORT) and _tcp_open(REDIS_HOST, REDIS_PORT) and _tcp_open(LS_HOST, LS_PORT)
pytestmark = pytest.mark.skipif(not INFRA_OK, reason="Live Postgres/Redis/LocalStack not running")


def _test_settings(suffix: str) -> Settings:
    return Settings(
        database_url=DB_DSN,
        redis_url=REDIS_URL,
        localstack_endpoint=LS_URL,
        task_queue_name=f"lev-test-task-{suffix}",
        dlq_queue_name=f"lev-test-dlq-{suffix}",
        response_queue_name=f"lev-test-resp-{suffix}",
        sqs_visibility_timeout=2,
        sqs_max_receive_count=3,
        llm_provider="mock",
    )


@pytest_asyncio.fixture
async def clean_infra():
    store = EventStore(DB_DSN, min_size=1, max_size=4)
    await store.start()
    await store.apply_schema()
    conn = await asyncpg.connect(dsn=DB_DSN)
    try:
        await conn.execute("TRUNCATE TABLE workflow_events, task_states, workflow_runs CASCADE")
    finally:
        await conn.close()
    r = Redis.from_url(REDIS_URL, decode_responses=True)
    await r.flushdb()
    yield store, r
    await r.aclose()
    await store.close()


async def _step_until_idle(orch: DurableDAGOrchestrator, worker: SQSWorker, max_rounds: int = 20) -> None:
    for _ in range(max_rounds):
        w = await worker.poll_once(wait_seconds=0, max_messages=10)
        o = await orch.poll_responses_once(wait_seconds=0)
        if w == 0 and o == 0:
            break


@pytest.mark.asyncio
async def test_conditional_branching_and_hitl_approval_flow(clean_infra):
    store, redis_client = clean_infra
    cfg = _test_settings("branch_hitl")
    broker = SQSBroker(cfg)
    await broker.initialize_queues()

    orch = DurableDAGOrchestrator(store, broker, cfg)
    backend = DeterministicMockBackend(latency_sec=0.0)
    worker = SQSWorker(
        broker,
        StepCache(redis_client, enabled=False),
        TwoTierModelRouter(cfg, backend=backend, retry_backoff_base=0.01),
        cfg,
        worker_id="test-w1",
    )

    spec = WorkflowSubmitRequest(
        name="Risk Gated HITL Pipeline",
        max_budget_usd=0.50,
        tasks=[
            TaskSpec(id="risk", prompt="Assess [SIMULATE_HIGH_RISK]", output_schema="RiskAssessment"),
            TaskSpec(
                id="mitigate",
                prompt="Mitigate HIGH: {risk.rationale}",
                dependencies=["risk"],
                output_schema="DecisionOutput",
                requires_approval=True,
                condition=ConditionSpec(dependency="risk", field="risk_level", operator="eq", value="HIGH"),
            ),
            TaskSpec(
                id="fast_track",
                prompt="Proceed LOW: {risk.rationale}",
                dependencies=["risk"],
                output_schema="DecisionOutput",
                condition=ConditionSpec(dependency="risk", field="risk_level", operator="ne", value="HIGH"),
            ),
        ],
    )
    run_id = await orch.submit_run(spec)
    await _step_until_idle(orch, worker)

    mid = await store.get_run(run_id)
    assert mid["run"]["status"] == RunStatus.WAITING_APPROVAL.value
    by_id = {t["task_id"]: t["status"] for t in mid["tasks"]}
    assert by_id["risk"] == TaskStatus.COMPLETED.value
    assert by_id["fast_track"] == TaskStatus.SKIPPED.value
    assert by_id["mitigate"] == TaskStatus.WAITING_APPROVAL.value

    # Operator approves HITL gate -> run resumes & completes
    assert await orch.approve_task(run_id, "mitigate", actor="garv", comment="LGTM") is True
    await _step_until_idle(orch, worker)

    done = await store.get_run(run_id)
    assert done["run"]["status"] == RunStatus.COMPLETED.value
    by_id_done = {t["task_id"]: t["status"] for t in done["tasks"]}
    assert by_id_done["mitigate"] == TaskStatus.COMPLETED.value
    assert by_id_done["fast_track"] == TaskStatus.SKIPPED.value


@pytest.mark.asyncio
async def test_orchestrator_crash_resume_zero_duplicate_llm_spend(clean_infra):
    """
    Proves durable event-sourced execution:
      - Complete t1 and t2 under Orchestrator #1
      - Destroy Orchestrator #1 (simulated SIGKILL)
      - Boot fresh Orchestrator #2 -> recover_inflight_runs() -> finish t3 & t4
      - Assert total LLM calls == 4 (0 duplicate calls on already-completed t1/t2!)
    """
    store, redis_client = clean_infra
    cfg = _test_settings("crash_resume")
    broker = SQSBroker(cfg)
    await broker.initialize_queues()

    backend = DeterministicMockBackend(latency_sec=0.0)
    worker = SQSWorker(
        broker,
        StepCache(redis_client, enabled=False),
        TwoTierModelRouter(cfg, backend=backend, retry_backoff_base=0.01),
        cfg,
        worker_id="crash-worker",
    )

    spec = WorkflowSubmitRequest(
        name="Crash Resume Chain",
        tasks=[
            TaskSpec(id="t1", prompt="Step 1", output_schema="TechSummary"),
            TaskSpec(id="t2", prompt="Step 2: {t1.summary}", dependencies=["t1"], output_schema="TechSummary"),
            TaskSpec(id="t3", prompt="Step 3: {t2.summary}", dependencies=["t2"], output_schema="TechSummary"),
            TaskSpec(id="t4", prompt="Step 4: {t3.summary}", dependencies=["t3"], output_schema="DecisionOutput"),
        ],
    )

    # Phase A: Orchestrator #1 completes t1 and t2 (t3 is enqueued to SQS)
    orch1 = DurableDAGOrchestrator(store, broker, cfg)
    run_id = await orch1.submit_run(spec)
    # Process t1
    assert await worker.poll_once(wait_seconds=0, max_messages=1) == 1
    assert await orch1.poll_responses_once(wait_seconds=0) == 1
    # Process t2
    assert await worker.poll_once(wait_seconds=0, max_messages=1) == 1
    assert await orch1.poll_responses_once(wait_seconds=0) == 1
    assert backend.call_count == 2

    # SIMULATE SIGKILL: drop orch1 completely
    del orch1

    # Phase B: Brand-new Orchestrator #2 boots from empty RAM, recovers from Postgres
    orch2 = DurableDAGOrchestrator(store, broker, cfg)
    recovered_count = await orch2.recover_inflight_runs()
    assert recovered_count == 1

    await _step_until_idle(orch2, worker)
    final = await store.get_run(run_id)
    assert final["run"]["status"] == RunStatus.COMPLETED.value
    assert all(t["status"] == TaskStatus.COMPLETED.value for t in final["tasks"])
    # CRITICAL INVARIANT: exactly 4 LLM invocations total — 0 re-billing of t1 or t2!
    assert backend.call_count == 4


@pytest.mark.asyncio
async def test_finops_hard_budget_circuit_breaker_and_bfs_cascade(clean_infra):
    store, redis_client = clean_infra
    cfg = _test_settings("budget_bfs")
    broker = SQSBroker(cfg)
    await broker.initialize_queues()

    orch = DurableDAGOrchestrator(store, broker, cfg)
    backend = DeterministicMockBackend(latency_sec=0.0)
    worker = SQSWorker(
        broker,
        StepCache(redis_client, enabled=False),
        TwoTierModelRouter(cfg, backend=backend, retry_backoff_base=0.01),
        cfg,
        worker_id="finops-worker",
    )

    # 1. Hard-budget circuit breaker: t1 costs ~$0.325 > max_budget_usd=$0.05 -> t2 halted!
    budget_spec = WorkflowSubmitRequest(
        name="Budget Breaker Test",
        max_budget_usd=0.05,
        tasks=[
            TaskSpec(id="expensive_step", prompt="Run [SIMULATE_EXPENSIVE]", output_schema="TechSummary"),
            TaskSpec(id="downstream_blocked", prompt="After {expensive_step.summary}", dependencies=["expensive_step"]),
        ],
    )
    run_id = await orch.submit_run(budget_spec)
    await _step_until_idle(orch, worker)

    snap = await store.get_run(run_id)
    assert snap["run"]["status"] == RunStatus.BUDGET_HALTED.value
    st_map = {t["task_id"]: t["status"] for t in snap["tasks"]}
    assert st_map["expensive_step"] == TaskStatus.COMPLETED.value
    assert st_map["downstream_blocked"] == TaskStatus.BUDGET_HALTED.value
    assert backend.call_count == 1  # downstream_blocked was NEVER invoked!

    # 2. BFS Cascade Cancellation on terminal failure (orthogonal branch still succeeds)
    fail_spec = WorkflowSubmitRequest(
        name="BFS Cascade Test",
        tasks=[
            TaskSpec(id="fail_root", prompt="Fail [SIMULATE_TERMINAL_ERROR]"),
            TaskSpec(id="child_1", prompt="Child {fail_root}", dependencies=["fail_root"]),
            TaskSpec(id="grandchild_1", prompt="Grandchild {child_1}", dependencies=["child_1"]),
            TaskSpec(id="orthogonal_ok", prompt="Independent healthy task", output_schema="TechSummary"),
        ],
    )
    fail_run = await orch.submit_run(fail_spec)
    await _step_until_idle(orch, worker)
    fsnap = await store.get_run(fail_run)
    assert fsnap["run"]["status"] == RunStatus.FAILED.value
    fst = {t["task_id"]: t["status"] for t in fsnap["tasks"]}
    assert fst["fail_root"] == TaskStatus.FAILED.value
    assert fst["child_1"] == TaskStatus.CANCELLED.value
    assert fst["grandchild_1"] == TaskStatus.CANCELLED.value
    assert fst["orthogonal_ok"] == TaskStatus.COMPLETED.value
