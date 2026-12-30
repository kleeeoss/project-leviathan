"""FastAPI Control Plane (:8080): Workflow Submission, HITL Approvals, SSE Events, DLQ Redrive, Metrics."""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import Any, List
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse
from redis.asyncio import Redis

from leviathan.broker.sqs import SQSBroker
from leviathan.config import Settings, get_settings
from leviathan.engine.orchestrator import DurableDAGOrchestrator
from leviathan.observability.metrics import DLQ_REDRIVES_TOTAL, render_metrics
from leviathan.schemas import (
    ApprovalRequest,
    RunDetailResponse,
    RunStatus,
    TaskStateResponse,
    TaskStatus,
    WorkflowSubmitRequest,
)
from leviathan.storage.store import EventStore

logger = logging.getLogger("leviathan.api")


def _parse_json(val: Any) -> Any:
    if isinstance(val, str):
        return json.loads(val)
    return val


def _format_run(snapshot: dict) -> RunDetailResponse:
    run = snapshot["run"]
    tasks = [
        TaskStateResponse(
            task_id=t["task_id"],
            status=TaskStatus(t["status"]),
            dependencies=_parse_json(t["dependencies"]) or [],
            output_schema=t["output_schema"],
            requires_approval=bool(t["requires_approval"]),
            result=_parse_json(t["result_json"]),
            error=t["error_text"],
            model_tier=t["model_tier"],
            model_id=t["model_id"],
            cache_hit=bool(t["cache_hit"]),
            usage=_parse_json(t["usage_json"]),
            attempts=int(t["attempts"] or 0),
        )
        for t in snapshot["tasks"]
    ]
    return RunDetailResponse(
        run_id=run["id"],
        name=run["name"],
        status=RunStatus(run["status"]),
        max_budget_usd=float(run["max_budget_usd"]),
        total_prompt_tokens=int(run["total_prompt_tokens"]),
        total_candidates_tokens=int(run["total_candidates_tokens"]),
        total_tokens=int(run["total_tokens"]),
        total_cost_usd=round(float(run["total_cost_usd"]), 6),
        has_unknown_usage=bool(run["has_unknown_usage"]),
        created_at=run["created_at"],
        updated_at=run["updated_at"],
        tasks=tasks,
    )


def create_control_plane_app(
    settings: Settings | None = None,
    start_response_loop: bool = True,
) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = EventStore(cfg.database_url, min_size=cfg.db_pool_min, max_size=cfg.db_pool_max)
        broker = SQSBroker(cfg)
        redis_client = Redis.from_url(cfg.redis_url, decode_responses=True)

        await store.start()
        await store.apply_schema()
        await broker.initialize_queues()

        orchestrator = DurableDAGOrchestrator(store, broker, cfg)
        recovered = await orchestrator.recover_inflight_runs()
        if recovered:
            logger.info("Recovered %d in-flight workflow runs on startup", recovered)

        stop_event = asyncio.Event()
        loop_task = None
        if start_response_loop:
            loop_task = asyncio.create_task(orchestrator.run_response_loop(stop_event), name="sqs-response-loop")

        app.state.settings = cfg
        app.state.store = store
        app.state.broker = broker
        app.state.redis = redis_client
        app.state.orchestrator = orchestrator

        try:
            yield
        finally:
            stop_event.set()
            if loop_task is not None:
                loop_task.cancel()
                try:
                    await loop_task
                except asyncio.CancelledError:
                    pass
            await redis_client.aclose()
            await store.close()

    app = FastAPI(
        title="Leviathan V2 — Durable Multi-Agent DAG Control Plane",
        version="2.0.0",
        lifespan=lifespan,
    )

    @app.get("/health", tags=["ops"])
    async def health() -> dict:
        return {"status": "ok", "service": "leviathan-control-plane", "version": "2.0.0", "node_id": cfg.node_id}

    @app.get("/ready", tags=["ops"])
    async def ready(request: Request):
        try:
            await request.app.state.store.ping()
            await request.app.state.redis.ping()
            await request.app.state.broker.ping()
            return {"status": "ready", "postgres": "ok", "redis": "ok", "sqs": "ok"}
        except Exception as exc:
            return JSONResponse(status_code=503, content={"status": "not_ready", "error": str(exc)})

    @app.get("/metrics", tags=["ops"])
    async def metrics() -> Response:
        data, ctype = render_metrics()
        return Response(content=data, media_type=ctype)

    @app.post("/runs", response_model=RunDetailResponse, status_code=status.HTTP_201_CREATED, tags=["workflows"])
    async def submit_run(payload: WorkflowSubmitRequest, request: Request) -> RunDetailResponse:
        orch: DurableDAGOrchestrator = request.app.state.orchestrator
        try:
            run_id = await orch.submit_run(payload)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        snapshot = await request.app.state.store.get_run(run_id)
        return _format_run(snapshot)

    @app.get("/runs", tags=["workflows"])
    async def list_runs(request: Request, limit: int = Query(default=50, ge=1, le=200)) -> dict:
        runs = await request.app.state.store.list_runs(limit=limit)
        return {"runs": runs}

    @app.get("/runs/{run_id}", response_model=RunDetailResponse, tags=["workflows"])
    async def get_run(run_id: UUID, request: Request) -> RunDetailResponse:
        snapshot = await request.app.state.store.get_run(run_id)
        if snapshot is None:
            raise HTTPException(status_code=404, detail="Workflow run not found")
        return _format_run(snapshot)

    @app.get("/runs/{run_id}/events", tags=["workflows"])
    async def stream_events(
        run_id: UUID,
        request: Request,
        follow: bool = Query(default=False),
    ):
        store: EventStore = request.app.state.store
        if await store.get_run(run_id) is None:
            raise HTTPException(status_code=404, detail="Workflow run not found")

        if not follow:
            events = await store.get_events(run_id, after_seq=0)
            return {"run_id": str(run_id), "events": events}

        async def event_generator():
            last_seq = 0
            for _ in range(120):
                events = await store.get_events(run_id, after_seq=last_seq)
                for ev in events:
                    last_seq = int(ev["seq"])
                    yield f"id: {last_seq}\nevent: {ev['event_type']}\ndata: {json.dumps(ev, default=str)}\n\n"
                snap = await store.get_run(run_id)
                if snap and RunStatus(snap["run"]["status"]) in (
                    RunStatus.COMPLETED,
                    RunStatus.FAILED,
                    RunStatus.BUDGET_HALTED,
                ):
                    break
                await asyncio.sleep(0.25)

        return StreamingResponse(event_generator(), media_type="text/event-stream")

    @app.post("/runs/{run_id}/tasks/{task_id}/approve", response_model=RunDetailResponse, tags=["hitl"])
    async def approve_task(
        run_id: UUID,
        task_id: str,
        payload: ApprovalRequest,
        request: Request,
    ) -> RunDetailResponse:
        orch: DurableDAGOrchestrator = request.app.state.orchestrator
        ok = await orch.approve_task(run_id, task_id, actor=payload.actor, comment=payload.comment)
        if not ok:
            raise HTTPException(status_code=409, detail="Task is not awaiting approval or budget exceeded")
        return _format_run(await request.app.state.store.get_run(run_id))

    @app.post("/runs/{run_id}/tasks/{task_id}/reject", response_model=RunDetailResponse, tags=["hitl"])
    async def reject_task(
        run_id: UUID,
        task_id: str,
        payload: ApprovalRequest,
        request: Request,
    ) -> RunDetailResponse:
        orch: DurableDAGOrchestrator = request.app.state.orchestrator
        ok = await orch.reject_task(run_id, task_id, actor=payload.actor, comment=payload.comment)
        if not ok:
            raise HTTPException(status_code=409, detail="Task is not awaiting approval")
        return _format_run(await request.app.state.store.get_run(run_id))

    @app.get("/dlq", tags=["dlq"])
    async def inspect_dlq(request: Request) -> dict:
        data = await request.app.state.broker.inspect_dlq()
        return {"dlq": data[0]}

    @app.post("/dlq/redrive", tags=["dlq"])
    async def redrive_dlq(request: Request, max_messages: int = Query(default=10, ge=1, le=100)) -> dict:
        moved = await request.app.state.broker.redrive_dlq(max_messages=max_messages)
        if moved > 0:
            DLQ_REDRIVES_TOTAL.inc(moved)
        return {"redriven_messages": moved}

    return app


app = create_control_plane_app()
