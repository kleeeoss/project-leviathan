"""
Empirical Chaos & FinOps Benchmark Suite for Leviathan V2.

Runs against the live 6-container Docker Compose cluster
(postgres, redis, localstack, orchestrator :8080, worker-1, worker-2):
  1. Cold DAG run vs Warm Redis Step Cache replay (latency & 100% cost reduction)
  2. Real Docker `SIGKILL` of orchestrator mid-DAG -> restart -> 100% completion from Postgres event log
  3. FinOps Hard-Budget Circuit Breaker halting runaway workflow
  4. Live Google Cloud Vertex AI (ADC `gemini-3.5-flash-lite`) structured Pydantic V2 execution proof
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import time

import httpx

from leviathan.config import Settings
from leviathan.worker.router import TwoTierModelRouter

API_URL = os.getenv("LEVIATHAN_API_URL", "http://127.0.0.1:8080")


async def wait_for_run(client: httpx.AsyncClient, run_id: str, timeout: float = 30.0) -> dict:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        r = await client.get(f"{API_URL}/runs/{run_id}")
        r.raise_for_status()
        body = r.json()
        if body["status"] in ("COMPLETED", "FAILED", "BUDGET_HALTED", "WAITING_APPROVAL"):
            return body
        await asyncio.sleep(0.2)
    raise TimeoutError(f"Run {run_id} did not settle within {timeout}s")


async def run_benchmarks() -> dict:
    results: dict = {}

    async with httpx.AsyncClient(timeout=20.0) as client:
        # 1. Cold vs Warm Redis Step Cache Replay (4-task DAG)
        dag_payload = {
            "name": "Cache & Routing Benchmark DAG",
            "max_budget_usd": 0.50,
            "tasks": [
                {"id": "aws", "prompt": "Summarize AWS SQS architecture", "dependencies": [], "output_schema": "TechSummary"},
                {"id": "gcp", "prompt": "Summarize GCP Pub/Sub architecture", "dependencies": [], "output_schema": "TechSummary"},
                {"id": "escalate", "prompt": "Validate strict schema [SIMULATE_FAST_SCHEMA_FAIL]", "dependencies": [], "output_schema": "TechSummary"},
                {
                    "id": "compare",
                    "prompt": "Compare {aws.summary} vs {gcp.summary} and note {escalate.service_name}",
                    "dependencies": ["aws", "gcp", "escalate"],
                    "output_schema": "ComparisonOutput",
                },
            ],
        }

        t0 = time.perf_counter()
        r1 = await client.post(f"{API_URL}/runs", json=dag_payload)
        r1.raise_for_status()
        cold = await wait_for_run(client, r1.json()["run_id"])
        cold_ms = (time.perf_counter() - t0) * 1000.0

        t1 = time.perf_counter()
        r2 = await client.post(f"{API_URL}/runs", json=dag_payload)
        r2.raise_for_status()
        warm = await wait_for_run(client, r2.json()["run_id"])
        warm_ms = (time.perf_counter() - t1) * 1000.0

        escalate_task = next(t for t in cold["tasks"] if t["task_id"] == "escalate")
        results["cold_vs_warm_cache"] = {
            "cold_status": cold["status"],
            "cold_elapsed_ms": round(cold_ms, 1),
            "cold_cost_usd": cold["total_cost_usd"],
            "cold_tokens": cold["total_tokens"],
            "fast_to_strong_escalation_verified": escalate_task["model_tier"] == "strong" and escalate_task["attempts"] == 3,
            "warm_status": warm["status"],
            "warm_elapsed_ms": round(warm_ms, 1),
            "warm_cost_usd": warm["total_cost_usd"],
            "warm_cache_hits": sum(1 for t in warm["tasks"] if t["cache_hit"]),
            "cost_savings_pct": 100.0 if cold["total_cost_usd"] > 0 and warm["total_cost_usd"] == 0.0 else 0.0,
        }

        # 2. Live Docker SIGKILL Orchestrator Crash-Resume Proof
        chaos_dag = {
            "name": "Live Docker SIGKILL Crash-Resume DAG",
            "max_budget_usd": 0.50,
            "tasks": [
                {"id": "s1", "prompt": "Chaos stage 1", "dependencies": [], "output_schema": "TechSummary", "use_cache": False},
                {"id": "s2", "prompt": "Chaos stage 2: {s1.summary}", "dependencies": ["s1"], "output_schema": "TechSummary", "use_cache": False},
                {"id": "s3", "prompt": "Chaos stage 3: {s2.summary}", "dependencies": ["s2"], "output_schema": "DecisionOutput", "use_cache": False},
            ],
        }
        rc = await client.post(f"{API_URL}/runs", json=chaos_dag)
        rc.raise_for_status()
        chaos_run_id = rc.json()["run_id"]

        # Immediately SIGKILL the live orchestrator Docker container mid-flight, then restart it!
        t_kill = time.perf_counter()
        subprocess.run(["docker", "kill", "-s", "SIGKILL", "leviathan-orchestrator-1"], check=True, capture_output=True)
        subprocess.run(["docker", "compose", "start", "orchestrator"], check=True, capture_output=True)

        # Wait for orchestrator HTTP API to come back healthy and finish recovering the DAG
        for _ in range(40):
            try:
                h = await client.get(f"{API_URL}/ready")
                if h.status_code == 200:
                    break
            except Exception:
                pass
            await asyncio.sleep(0.25)

        recovered = await wait_for_run(client, chaos_run_id, timeout=30.0)
        events = (await client.get(f"{API_URL}/runs/{chaos_run_id}/events")).json()["events"]
        results["live_docker_sigkill_recovery"] = {
            "run_id": chaos_run_id,
            "final_status": recovered["status"],
            "completed_tasks": sum(1 for t in recovered["tasks"] if t["status"] == "COMPLETED"),
            "total_tasks": len(recovered["tasks"]),
            "recovery_elapsed_sec": round(time.perf_counter() - t_kill, 2),
            "durable_events_logged": len(events),
        }

        # 3. FinOps Hard-Budget Circuit Breaker
        budget_dag = {
            "name": "FinOps Hard-Budget Kill Switch",
            "max_budget_usd": 0.05,
            "tasks": [
                {"id": "heavy", "prompt": "Run [SIMULATE_EXPENSIVE]", "dependencies": [], "output_schema": "TechSummary", "use_cache": False},
                {"id": "blocked", "prompt": "Should never execute {heavy.summary}", "dependencies": ["heavy"], "use_cache": False},
            ],
        }
        rb = await client.post(f"{API_URL}/runs", json=budget_dag)
        rb.raise_for_status()
        halted = await wait_for_run(client, rb.json()["run_id"])
        results["finops_budget_breaker"] = {
            "final_status": halted["status"],
            "spent_usd": halted["total_cost_usd"],
            "max_budget_usd": halted["max_budget_usd"],
            "blocked_task_status": next(t["status"] for t in halted["tasks"] if t["task_id"] == "blocked"),
        }

    # 4. Live Google Cloud Vertex AI (ADC) Structured Pydantic V2 Check
    live_cfg = Settings(
        llm_provider="vertex",
        vertex_project_id=os.getenv("VERTEX_PROJECT_ID", "project-6d3877ae-baae-4159-a77"),
        vertex_location=os.getenv("VERTEX_LOCATION", "global"),
        fast_model_id=os.getenv("FAST_MODEL_ID", "gemini-3.5-flash-lite"),
    )
    live_router = TwoTierModelRouter(live_cfg)
    t_live = time.perf_counter()
    live_res = await live_router.execute(
        prompt="Summarize how AWS SQS RedrivePolicy and Dead-Letter Queues isolate poison messages.",
        output_schema="TechSummary",
        preferred_tier="fast",
        allow_escalation=False,
    )
    results["live_vertex_ai_structured_output"] = {
        "success": live_res.success,
        "model_id": live_res.model_id,
        "latency_ms": round((time.perf_counter() - t_live) * 1000.0, 1),
        "usage": live_res.usage,
        "service_name": live_res.result.get("service_name") if isinstance(live_res.result, dict) else None,
    }

    print(json.dumps(results, indent=2))
    return results


if __name__ == "__main__":
    asyncio.run(run_benchmarks())
