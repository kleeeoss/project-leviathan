"""Tests for FastAPI Control Plane endpoints and LocalStack SQS Dead-Letter Queue (DLQ) Redrive."""

from __future__ import annotations

import asyncio
import os
import socket

import asyncpg
import httpx
import pytest
import pytest_asyncio
from redis.asyncio import Redis

from leviathan.api.app import create_control_plane_app
from leviathan.broker.sqs import SQSBroker
from leviathan.config import Settings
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


pytestmark = pytest.mark.skipif(
    not (_tcp_open(PG_HOST, PG_PORT) and _tcp_open(REDIS_HOST, REDIS_PORT) and _tcp_open(LS_HOST, LS_PORT)),
    reason="Live Postgres/Redis/LocalStack not running",
)


@pytest_asyncio.fixture
async def clean_dlq_env():
    r = Redis.from_url(REDIS_URL, decode_responses=True)
    await r.flushdb()
    yield r
    await r.aclose()


@pytest.mark.asyncio
async def test_poison_message_moves_to_dlq_and_api_redrives_it(clean_dlq_env):
    redis_client = clean_dlq_env
    cfg = Settings(
        database_url=DB_DSN,
        redis_url=REDIS_URL,
        localstack_endpoint=LS_URL,
        task_queue_name="lev-dlq-test-task",
        dlq_queue_name="lev-dlq-test-dlq",
        response_queue_name="lev-dlq-test-resp",
        sqs_visibility_timeout=2,
        sqs_max_receive_count=2,
        llm_provider="mock",
    )
    app = create_control_plane_app(settings=cfg, start_response_loop=False)

    async with app.router.lifespan_context(app):
        broker: SQSBroker = app.state.broker
        # Purge any prior messages
        async with broker.client() as sqs:
            for q in (broker.task_queue_url, broker.dlq_queue_url, broker.response_queue_url):
                try:
                    await sqs.purge_queue(QueueUrl=q)
                except Exception:
                    pass

        worker = SQSWorker(
            broker,
            StepCache(redis_client, enabled=False),
            TwoTierModelRouter(cfg, backend=DeterministicMockBackend(latency_sec=0.0)),
            cfg,
            worker_id="dlq-worker",
        )

        # Inject a malformed poison message -> worker refuses to delete -> SQS moves to DLQ after maxReceiveCount=2
        async with broker.client() as sqs:
            await sqs.send_message(QueueUrl=broker.task_queue_url, MessageBody="{invalid-json-poison")

        # Poll until LocalStack SQS visibility timeout expires across maxReceiveCount=2 and redrives to DLQ
        dlq_depth = 0
        for _ in range(6):
            await worker.poll_once(wait_seconds=0, max_messages=5)
            snap = await broker.inspect_dlq(max_messages=5)
            dlq_depth = snap[0]["approximate_depth"]
            if dlq_depth >= 1:
                break
            await asyncio.sleep(2.5)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://lev-test") as client:
            ready = await client.get("/ready")
            assert ready.status_code == 200
            assert ready.json()["sqs"] == "ok"

            dlq_resp = await client.get("/dlq")
            assert dlq_resp.status_code == 200
            assert dlq_resp.json()["dlq"]["approximate_depth"] >= 1

            redrive = await client.post("/dlq/redrive", params={"max_messages": 5})
            assert redrive.status_code == 200
            assert redrive.json()["redriven_messages"] >= 1
