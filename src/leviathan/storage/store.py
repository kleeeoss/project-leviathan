"""Event-sourced PostgreSQL 16 persistence layer for durable DAG execution."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional
from uuid import UUID

import asyncpg

from leviathan.schemas import RunStatus, TaskStatus, WorkflowSubmitRequest


class EventStore:
    """
    Persists workflow runs, materialized task states, and append-only audit events inside
    ACID PostgreSQL transactions so orchestrator crashes never lose progress or double-bill.
    """

    def __init__(self, dsn: str, min_size: int = 2, max_size: int = 10) -> None:
        self._dsn = dsn
        self._min_size = min_size
        self._max_size = max_size
        self._pool: asyncpg.Pool | None = None

    async def start(self) -> None:
        if self._pool is not None:
            return
        self._pool = await asyncpg.create_pool(
            dsn=self._dsn,
            min_size=self._min_size,
            max_size=self._max_size,
            command_timeout=15.0,
        )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    def _pool_req(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("EventStore pool is not initialized")
        return self._pool

    async def apply_schema(self) -> None:
        sql = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
        async with self._pool_req().acquire() as conn:
            await conn.execute(sql)

    async def ping(self) -> bool:
        async with self._pool_req().acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            return val == 1

    async def create_run(self, spec: WorkflowSubmitRequest) -> UUID:
        async with self._pool_req().acquire() as conn:
            async with conn.transaction():
                run_id = await conn.fetchval(
                    """
                    INSERT INTO workflow_runs (name, status, max_budget_usd, spec_json)
                    VALUES ($1, $2, $3, $4::jsonb)
                    RETURNING id
                    """,
                    spec.name,
                    RunStatus.RUNNING.value,
                    spec.max_budget_usd,
                    spec.model_dump_json(),
                )
                for task in spec.tasks:
                    await conn.execute(
                        """
                        INSERT INTO task_states (
                            run_id, task_id, status, dependencies, output_schema,
                            requires_approval, condition_json, preferred_tier,
                            allow_escalation, use_cache, prompt_template
                        )
                        VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7::jsonb, $8, $9, $10, $11)
                        """,
                        run_id,
                        task.id,
                        TaskStatus.PENDING.value,
                        json.dumps(task.dependencies),
                        task.output_schema,
                        task.requires_approval,
                        task.condition.model_dump_json() if task.condition else None,
                        task.preferred_tier,
                        task.allow_escalation,
                        task.use_cache,
                        task.prompt,
                    )
                await conn.execute(
                    """
                    INSERT INTO workflow_events (run_id, task_id, event_type, payload)
                    VALUES ($1, NULL, 'RUN_CREATED', $2::jsonb)
                    """,
                    run_id,
                    json.dumps({"name": spec.name, "task_count": len(spec.tasks), "max_budget_usd": spec.max_budget_usd}),
                )
                return run_id

    async def get_run(self, run_id: UUID) -> Optional[Dict[str, Any]]:
        async with self._pool_req().acquire() as conn:
            run_row = await conn.fetchrow("SELECT * FROM workflow_runs WHERE id = $1", run_id)
            if run_row is None:
                return None
            task_rows = await conn.fetch(
                "SELECT * FROM task_states WHERE run_id = $1 ORDER BY task_id ASC",
                run_id,
            )
        return {
            "run": dict(run_row),
            "tasks": [dict(r) for r in task_rows],
        }

    async def list_runs(self, limit: int = 50) -> List[Dict[str, Any]]:
        async with self._pool_req().acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, name, status, max_budget_usd, total_tokens, total_cost_usd,
                       has_unknown_usage, created_at, updated_at
                FROM workflow_runs
                ORDER BY created_at DESC
                LIMIT $1
                """,
                limit,
            )
        return [dict(r) for r in rows]

    async def list_inflight_run_ids(self) -> List[UUID]:
        async with self._pool_req().acquire() as conn:
            rows = await conn.fetch(
                "SELECT id FROM workflow_runs WHERE status IN ('RUNNING', 'WAITING_APPROVAL') ORDER BY created_at ASC"
            )
        return [r["id"] for r in rows]

    async def transition_task(
        self,
        run_id: UUID,
        task_id: str,
        new_status: TaskStatus,
        event_type: str,
        event_payload: Optional[Dict[str, Any]] = None,
        result: Any = None,
        error: Optional[str] = None,
        model_tier: Optional[str] = None,
        model_id: Optional[str] = None,
        cache_hit: bool = False,
        usage: Optional[Dict[str, Any]] = None,
        attempts: Optional[int] = None,
        apply_finops: bool = False,
    ) -> bool:
        """
        Atomically updates task state, optionally increments run FinOps counters (guarded against
        duplicate terminal deliveries), and appends a durable audit event to `workflow_events`.
        Returns True if the transition was applied, False if skipped by idempotency guard.
        """
        async with self._pool_req().acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    SELECT status FROM task_states
                    WHERE run_id = $1 AND task_id = $2
                    FOR UPDATE
                    """,
                    run_id,
                    task_id,
                )
                if row is None:
                    return False

                current = TaskStatus(row["status"])
                # Idempotency guard: never re-apply terminal completion/failure or double-count FinOps
                if current in (
                    TaskStatus.COMPLETED,
                    TaskStatus.FAILED,
                    TaskStatus.CANCELLED,
                    TaskStatus.SKIPPED,
                    TaskStatus.BUDGET_HALTED,
                ):
                    return False

                await conn.execute(
                    """
                    UPDATE task_states
                    SET status = $1,
                        result_json = COALESCE($2::jsonb, result_json),
                        error_text = COALESCE($3, error_text),
                        model_tier = COALESCE($4, model_tier),
                        model_id = COALESCE($5, model_id),
                        cache_hit = ($6 OR cache_hit),
                        usage_json = COALESCE($7::jsonb, usage_json),
                        attempts = COALESCE($8, attempts),
                        updated_at = NOW()
                    WHERE run_id = $9 AND task_id = $10
                    """,
                    new_status.value,
                    json.dumps(result) if result is not None else None,
                    error,
                    model_tier,
                    model_id,
                    cache_hit,
                    json.dumps(usage) if usage is not None else None,
                    attempts,
                    run_id,
                    task_id,
                )

                if apply_finops and usage is not None:
                    if usage.get("status") == "RECORDED":
                        await conn.execute(
                            """
                            UPDATE workflow_runs
                            SET total_prompt_tokens = total_prompt_tokens + $1,
                                total_candidates_tokens = total_candidates_tokens + $2,
                                total_tokens = total_tokens + $3,
                                total_cost_usd = total_cost_usd + $4,
                                updated_at = NOW()
                            WHERE id = $5
                            """,
                            int(usage.get("prompt_tokens") or 0),
                            int(usage.get("candidates_tokens") or 0),
                            int(usage.get("total_tokens") or 0),
                            float(usage.get("cost_usd") or 0.0),
                            run_id,
                        )
                    elif usage.get("status") == "UNKNOWN":
                        await conn.execute(
                            "UPDATE workflow_runs SET has_unknown_usage = TRUE, updated_at = NOW() WHERE id = $1",
                            run_id,
                        )

                await conn.execute(
                    """
                    INSERT INTO workflow_events (run_id, task_id, event_type, payload)
                    VALUES ($1, $2, $3, $4::jsonb)
                    """,
                    run_id,
                    task_id,
                    event_type,
                    json.dumps(event_payload or {}, default=str),
                )
                return True

    async def set_run_status(
        self,
        run_id: UUID,
        status: RunStatus,
        event_type: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> None:
        async with self._pool_req().acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "UPDATE workflow_runs SET status = $1, updated_at = NOW() WHERE id = $2",
                    status.value,
                    run_id,
                )
                await conn.execute(
                    """
                    INSERT INTO workflow_events (run_id, task_id, event_type, payload)
                    VALUES ($1, NULL, $2, $3::jsonb)
                    """,
                    run_id,
                    event_type,
                    json.dumps(payload or {}, default=str),
                )

    async def get_events(self, run_id: UUID, after_seq: int = 0) -> List[Dict[str, Any]]:
        async with self._pool_req().acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT seq, run_id, task_id, event_type, payload, created_at
                FROM workflow_events
                WHERE run_id = $1 AND seq > $2
                ORDER BY seq ASC
                """,
                run_id,
                after_seq,
            )
        out = []
        for r in rows:
            item = dict(r)
            if isinstance(item["payload"], str):
                item["payload"] = json.loads(item["payload"])
            out.append(item)
        return out
