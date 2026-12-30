"""Durable Event-Sourced DAG Orchestrator with Crash-Resume, HITL, Conditional Routing, and FinOps Circuit Breaker."""

from __future__ import annotations

import asyncio
import collections
import json
import logging
from typing import Any, Dict, List, Optional
from uuid import UUID

from leviathan.broker.sqs import SQSBroker
from leviathan.config import Settings
from leviathan.engine.validator import ResultWrapper, evaluate_condition, validate_workflow_dag
from leviathan.observability.metrics import (
    FINOPS_BUDGET_HALTS_TOTAL,
    FINOPS_COST_USD_TOTAL,
    ORCHESTRATOR_RECOVERIES_TOTAL,
    RUNS_TOTAL,
    TASKS_PROCESSED_TOTAL,
)
from leviathan.schemas import (
    ConditionSpec,
    RunStatus,
    TERMINAL_TASK_STATUSES,
    TaskStatus,
    WorkflowSubmitRequest,
)
from leviathan.storage.store import EventStore

logger = logging.getLogger("leviathan.orchestrator")


def _parse_json_col(val: Any) -> Any:
    if isinstance(val, str):
        return json.loads(val)
    return val


class DurableDAGOrchestrator:
    """
    Event-sourced distributed DAG control plane:
      - Zero in-memory single point of failure: all state lives in PostgreSQL (`EventStore`)
      - Crash-resume recovery replays in-flight runs without re-billing completed tasks
      - Pre-enqueue FinOps hard-budget circuit breaker (`BUDGET_HALTED`)
      - Conditional branching (`SKIPPED` propagation without false failure)
      - Human-in-the-loop (HITL) approval gates (`WAITING_APPROVAL` -> approve/reject)
      - BFS failure cascade cancellation of transitive descendants
    """

    def __init__(self, store: EventStore, broker: SQSBroker, settings: Settings) -> None:
        self.store = store
        self.broker = broker
        self.settings = settings

    async def submit_run(self, spec: WorkflowSubmitRequest) -> UUID:
        validate_workflow_dag(spec.tasks)
        run_id = await self.store.create_run(spec)
        await self.advance_run(run_id)
        return run_id

    async def recover_inflight_runs(self) -> int:
        """
        Called on orchestrator boot after restart/SIGKILL.
        Re-evaluates every RUNNING / WAITING_APPROVAL run directly from PostgreSQL,
        skipping already COMPLETED/QUEUED nodes so zero LLM calls are duplicated.
        """
        run_ids = await self.store.list_inflight_run_ids()
        for rid in run_ids:
            ORCHESTRATOR_RECOVERIES_TOTAL.inc()
            logger.info("Recovering in-flight DAG run %s from PostgreSQL event store", rid)
            await self.advance_run(rid)
        return len(run_ids)

    async def approve_task(self, run_id: UUID, task_id: str, actor: str, comment: str = "") -> bool:
        snapshot = await self.store.get_run(run_id)
        if snapshot is None:
            return False
        tasks_map = {t["task_id"]: t for t in snapshot["tasks"]}
        row = tasks_map.get(task_id)
        if row is None or TaskStatus(row["status"]) != TaskStatus.WAITING_APPROVAL:
            return False

        # Re-check budget before releasing HITL task
        run = snapshot["run"]
        if float(run["total_cost_usd"]) >= float(run["max_budget_usd"]):
            await self._halt_for_budget(run_id, tasks_map, float(run["total_cost_usd"]), float(run["max_budget_usd"]))
            return False

        resolved_prompt = self._render_prompt(row, tasks_map)
        await self._enqueue_task(run_id, row, resolved_prompt, approval_meta={"approved_by": actor, "comment": comment})
        await self.store.set_run_status(run_id, RunStatus.RUNNING, "RUN_RESUMED_AFTER_APPROVAL", {"task_id": task_id, "actor": actor})
        return True

    async def reject_task(self, run_id: UUID, task_id: str, actor: str, comment: str = "") -> bool:
        snapshot = await self.store.get_run(run_id)
        if snapshot is None:
            return False
        tasks_map = {t["task_id"]: t for t in snapshot["tasks"]}
        row = tasks_map.get(task_id)
        if row is None or TaskStatus(row["status"]) != TaskStatus.WAITING_APPROVAL:
            return False

        await self.store.transition_task(
            run_id=run_id,
            task_id=task_id,
            new_status=TaskStatus.FAILED,
            event_type="TASK_APPROVAL_REJECTED",
            event_payload={"actor": actor, "comment": comment},
            error=f"Rejected by {actor}: {comment or 'manual rejection'}",
        )
        await self._cascade_cancel(run_id, task_id, tasks_map)
        await self.advance_run(run_id)
        return True

    def _build_adj(self, tasks_map: Dict[str, dict]) -> Dict[str, List[str]]:
        adj: Dict[str, List[str]] = collections.defaultdict(list)
        for tid, row in tasks_map.items():
            for dep in _parse_json_col(row["dependencies"]) or []:
                adj[dep].append(tid)
        return adj

    async def _cascade_cancel(self, run_id: UUID, failed_task_id: str, tasks_map: Dict[str, dict]) -> None:
        adj = self._build_adj(tasks_map)
        queue = collections.deque(adj.get(failed_task_id, []))
        visited = set(queue)
        while queue:
            desc = queue.popleft()
            st = TaskStatus(tasks_map[desc]["status"])
            if st in (TaskStatus.PENDING, TaskStatus.WAITING_APPROVAL):
                await self.store.transition_task(
                    run_id=run_id,
                    task_id=desc,
                    new_status=TaskStatus.CANCELLED,
                    event_type="TASK_CASCADE_CANCELLED",
                    event_payload={"failed_ancestor": failed_task_id},
                )
                tasks_map[desc]["status"] = TaskStatus.CANCELLED.value
            for child in adj.get(desc, []):
                if child not in visited:
                    visited.add(child)
                    queue.append(child)

    async def _halt_for_budget(
        self,
        run_id: UUID,
        tasks_map: Dict[str, dict],
        spent_usd: float,
        max_budget_usd: float,
    ) -> None:
        FINOPS_BUDGET_HALTS_TOTAL.inc()
        for tid, row in tasks_map.items():
            st = TaskStatus(row["status"])
            if st in (TaskStatus.PENDING, TaskStatus.WAITING_APPROVAL):
                await self.store.transition_task(
                    run_id=run_id,
                    task_id=tid,
                    new_status=TaskStatus.BUDGET_HALTED,
                    event_type="TASK_BUDGET_HALTED",
                    event_payload={"spent_usd": spent_usd, "max_budget_usd": max_budget_usd},
                )
                row["status"] = TaskStatus.BUDGET_HALTED.value
        await self.store.set_run_status(
            run_id,
            RunStatus.BUDGET_HALTED,
            "BUDGET_EXCEEDED",
            {"spent_usd": round(spent_usd, 6), "max_budget_usd": max_budget_usd},
        )
        RUNS_TOTAL.labels(status=RunStatus.BUDGET_HALTED.value).inc()

    def _render_prompt(self, row: dict, tasks_map: Dict[str, dict]) -> str:
        context: Dict[str, Any] = {}
        for dep in _parse_json_col(row["dependencies"]) or []:
            dep_res = _parse_json_col(tasks_map[dep]["result_json"])
            context[dep] = ResultWrapper(dep_res) if isinstance(dep_res, dict) else dep_res
        return str(row["prompt_template"]).format(**context)

    async def _enqueue_task(
        self,
        run_id: UUID,
        row: dict,
        resolved_prompt: str,
        approval_meta: Optional[dict] = None,
    ) -> None:
        task_id = row["task_id"]
        payload = {
            "run_id": str(run_id),
            "task_id": task_id,
            "prompt": resolved_prompt,
            "output_schema": row["output_schema"],
            "preferred_tier": row["preferred_tier"],
            "allow_escalation": bool(row["allow_escalation"]),
            "use_cache": bool(row["use_cache"]),
        }
        msg_id = await self.broker.send_task(payload)
        await self.store.transition_task(
            run_id=run_id,
            task_id=task_id,
            new_status=TaskStatus.QUEUED,
            event_type="TASK_QUEUED",
            event_payload={"sqs_message_id": msg_id, **(approval_meta or {})},
        )
        row["status"] = TaskStatus.QUEUED.value

    async def advance_run(self, run_id: UUID) -> None:
        """
        Deterministic state-machine stepper:
          1. Evaluates FinOps budget hard-stop before scheduling new work.
          2. Propagates SKIPPED across unselected conditional branches.
          3. Transitions ready HITL nodes to WAITING_APPROVAL or enqueues ready tasks to SQS.
          4. Finalizes RunStatus once all nodes reach terminal states.
        """
        snapshot = await self.store.get_run(run_id)
        if snapshot is None:
            return
        run = snapshot["run"]
        if RunStatus(run["status"]) in (RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.BUDGET_HALTED):
            return

        tasks_map = {t["task_id"]: t for t in snapshot["tasks"]}

        # Iterate until no more immediate SKIPPED/FAILED propagations occur
        made_progress = True
        while made_progress:
            made_progress = False
            spent = float(run["total_cost_usd"])
            budget = float(run["max_budget_usd"])

            for tid, row in tasks_map.items():
                if TaskStatus(row["status"]) != TaskStatus.PENDING:
                    continue

                deps = _parse_json_col(row["dependencies"]) or []
                dep_statuses = [TaskStatus(tasks_map[d]["status"]) for d in deps]
                if not all(st in TERMINAL_TASK_STATUSES for st in dep_statuses):
                    continue

                # Any failed/cancelled/halted dependency -> cascade cancel
                if any(st in (TaskStatus.FAILED, TaskStatus.CANCELLED, TaskStatus.BUDGET_HALTED) for st in dep_statuses):
                    await self.store.transition_task(
                        run_id=run_id,
                        task_id=tid,
                        new_status=TaskStatus.CANCELLED,
                        event_type="TASK_CASCADE_CANCELLED",
                        event_payload={"reason": "upstream_failed"},
                    )
                    row["status"] = TaskStatus.CANCELLED.value
                    made_progress = True
                    continue

                # Any skipped dependency -> cleanly skip downstream branch
                if any(st == TaskStatus.SKIPPED for st in dep_statuses):
                    await self.store.transition_task(
                        run_id=run_id,
                        task_id=tid,
                        new_status=TaskStatus.SKIPPED,
                        event_type="TASK_SKIPPED",
                        event_payload={"reason": "upstream_branch_skipped"},
                    )
                    row["status"] = TaskStatus.SKIPPED.value
                    made_progress = True
                    continue

                # Conditional branch predicate check
                cond_raw = _parse_json_col(row["condition_json"])
                if cond_raw:
                    cond = ConditionSpec(**cond_raw)
                    upstream_res = _parse_json_col(tasks_map[cond.dependency]["result_json"])
                    if not evaluate_condition(cond, upstream_res):
                        await self.store.transition_task(
                            run_id=run_id,
                            task_id=tid,
                            new_status=TaskStatus.SKIPPED,
                            event_type="TASK_CONDITION_FALSE_SKIPPED",
                            event_payload={"condition": cond_raw},
                        )
                        row["status"] = TaskStatus.SKIPPED.value
                        made_progress = True
                        continue

                # FinOps Hard-Budget Circuit Breaker BEFORE enqueuing new work
                if spent >= budget:
                    await self._halt_for_budget(run_id, tasks_map, spent, budget)
                    return

                # HITL Approval Gate
                if bool(row["requires_approval"]):
                    await self.store.transition_task(
                        run_id=run_id,
                        task_id=tid,
                        new_status=TaskStatus.WAITING_APPROVAL,
                        event_type="TASK_WAITING_APPROVAL",
                        event_payload={"task_id": tid},
                    )
                    row["status"] = TaskStatus.WAITING_APPROVAL.value
                    made_progress = True
                    continue

                # Render prompt template and enqueue to SQS
                try:
                    resolved = self._render_prompt(row, tasks_map)
                except (KeyError, AttributeError) as exc:
                    await self.store.transition_task(
                        run_id=run_id,
                        task_id=tid,
                        new_status=TaskStatus.FAILED,
                        event_type="TASK_TEMPLATE_ERROR",
                        error=str(exc),
                    )
                    row["status"] = TaskStatus.FAILED.value
                    await self._cascade_cancel(run_id, tid, tasks_map)
                    made_progress = True
                    continue

                await self._enqueue_task(run_id, row, resolved)
                made_progress = True

        # Determine aggregate RunStatus
        statuses = [TaskStatus(r["status"]) for r in tasks_map.values()]
        if all(st in TERMINAL_TASK_STATUSES for st in statuses):
            if any(st == TaskStatus.BUDGET_HALTED for st in statuses):
                final_status = RunStatus.BUDGET_HALTED
            elif any(st == TaskStatus.FAILED for st in statuses):
                final_status = RunStatus.FAILED
            else:
                final_status = RunStatus.COMPLETED
            await self.store.set_run_status(run_id, final_status, f"RUN_{final_status.value}")
            RUNS_TOTAL.labels(status=final_status.value).inc()
        elif any(st == TaskStatus.WAITING_APPROVAL for st in statuses) and not any(
            st in (TaskStatus.QUEUED, TaskStatus.RUNNING) for st in statuses
        ):
            if RunStatus(run["status"]) != RunStatus.WAITING_APPROVAL:
                await self.store.set_run_status(run_id, RunStatus.WAITING_APPROVAL, "RUN_WAITING_APPROVAL")

    async def process_response_message(self, message: dict, sqs_client) -> bool:
        """
        Process one response message from SQS Response Queue:
          - Malformed transient payload -> NOT deleted (retained for retry/investigation)
          - Valid terminal result / unknown run / duplicate delivery -> acknowledged & deleted
        """
        try:
            body = json.loads(message["Body"])
            run_id = UUID(body["run_id"])
            task_id = str(body["task_id"])
            status = TaskStatus(body["status"])
        except (json.JSONDecodeError, KeyError, ValueError) as exc:
            logger.warning("Transient malformed response message (retained in SQS): %s", exc)
            return False

        snapshot = await self.store.get_run(run_id)
        if snapshot is None:
            await sqs_client.delete_message(
                QueueUrl=self.broker.response_queue_url,
                ReceiptHandle=message["ReceiptHandle"],
            )
            return True

        usage = body.get("usage")
        tier = body.get("model_tier") or "unknown"
        cache_hit = bool(body.get("cache_hit", False))

        applied = await self.store.transition_task(
            run_id=run_id,
            task_id=task_id,
            new_status=status,
            event_type=f"TASK_{status.value}",
            event_payload={
                "model_tier": tier,
                "model_id": body.get("model_id"),
                "cache_hit": cache_hit,
                "attempts": body.get("attempts", 1),
                "usage": usage,
            },
            result=body.get("result"),
            error=body.get("error"),
            model_tier=tier,
            model_id=body.get("model_id"),
            cache_hit=cache_hit,
            usage=usage,
            attempts=int(body.get("attempts") or 1),
            apply_finops=True,
        )

        if applied:
            TASKS_PROCESSED_TOTAL.labels(
                status=status.value,
                tier=tier,
                cache_hit=str(cache_hit).lower(),
            ).inc()
            if usage and usage.get("status") == "RECORDED" and usage.get("cost_usd"):
                FINOPS_COST_USD_TOTAL.labels(tier=tier).inc(float(usage["cost_usd"]))

            if status == TaskStatus.FAILED:
                fresh = await self.store.get_run(run_id)
                if fresh:
                    tasks_map = {t["task_id"]: t for t in fresh["tasks"]}
                    await self._cascade_cancel(run_id, task_id, tasks_map)

            await self.advance_run(run_id)

        await sqs_client.delete_message(
            QueueUrl=self.broker.response_queue_url,
            ReceiptHandle=message["ReceiptHandle"],
        )
        return True

    async def poll_responses_once(self, wait_seconds: int = 1) -> int:
        processed = 0
        async with self.broker.client() as sqs:
            resp = await sqs.receive_message(
                QueueUrl=self.broker.response_queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=wait_seconds,
            )
            for msg in resp.get("Messages", []):
                if await self.process_response_message(msg, sqs):
                    processed += 1
        return processed

    async def run_response_loop(self, stop_event: asyncio.Event) -> None:
        logger.info("DurableDAGOrchestrator response loop listening on %s", self.broker.response_queue_url)
        while not stop_event.is_set():
            try:
                await self.poll_responses_once(wait_seconds=1)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Response loop error (retrying): %s", exc)
                await asyncio.sleep(0.5)
