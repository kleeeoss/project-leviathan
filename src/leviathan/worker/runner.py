"""Standalone Containerized SQS Worker with Lease Heartbeats, Step Cache, and 2-Tier Router."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from typing import Optional

from redis.asyncio import Redis

from leviathan.broker.sqs import SQSBroker
from leviathan.config import Settings, get_settings
from leviathan.observability.metrics import WORKER_TASK_LATENCY_SECONDS
from leviathan.schemas import TaskStatus
from leviathan.worker.cache import StepCache
from leviathan.worker.router import TwoTierModelRouter

logger = logging.getLogger("leviathan.worker.runner")


class SQSWorker:
    """
    Decoupled worker process consuming tasks from SQS:
      - Runs a background visibility-timeout heartbeat (`ChangeMessageVisibility`) while executing
      - Checks deterministic Redis Step Cache before calling LLM
      - Routes through 2-tier Fast -> Strong model router
      - Enforces strict queue semantics:
          * Transient infra/poison parse error -> retained in SQS until RedrivePolicy moves to DLQ
          * Terminal task result (COMPLETED or FAILED) -> published to Response Queue & deleted from Task Queue
    """

    def __init__(
        self,
        broker: SQSBroker,
        cache: StepCache,
        router: TwoTierModelRouter,
        settings: Settings,
        worker_id: Optional[str] = None,
    ) -> None:
        self.broker = broker
        self.cache = cache
        self.router = router
        self.settings = settings
        self.worker_id = worker_id or f"worker-{os.getpid()}"

    async def _heartbeat_loop(self, sqs_client, receipt_handle: str, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.settings.worker_heartbeat_interval_sec)
                break
            except asyncio.TimeoutError:
                try:
                    await sqs_client.change_message_visibility(
                        QueueUrl=self.broker.task_queue_url,
                        ReceiptHandle=receipt_handle,
                        VisibilityTimeout=self.settings.sqs_visibility_timeout,
                    )
                except Exception as exc:
                    logger.warning("[%s] Visibility heartbeat failed: %s", self.worker_id, exc)
                    break

    async def handle_message(self, message: dict, sqs_client) -> bool:
        t0 = time.perf_counter()
        receipt = message["ReceiptHandle"]
        try:
            body = json.loads(message["Body"])
            run_id = body["run_id"]
            task_id = body["task_id"]
            prompt = body["prompt"]
        except (json.JSONDecodeError, KeyError) as exc:
            # Poison / malformed message: do NOT delete -> SQS RedrivePolicy moves it to DLQ after maxReceiveCount
            logger.warning("[%s] Poison task payload retained for DLQ redrive: %s", self.worker_id, exc)
            return False

        # Support explicit chaos test directive to simulate transient worker crash/rejection -> DLQ
        if "[SIMULATE_POISON_CRASH]" in prompt:
            logger.warning("[%s] Simulated poison crash on task '%s' (retaining in SQS)", self.worker_id, task_id)
            return False

        output_schema = body.get("output_schema")
        preferred_tier = body.get("preferred_tier", "fast")
        allow_escalation = bool(body.get("allow_escalation", True))
        use_cache = bool(body.get("use_cache", True))

        hb_stop = asyncio.Event()
        hb_task = asyncio.create_task(self._heartbeat_loop(sqs_client, receipt, hb_stop))

        try:
            cached = None
            if use_cache:
                try:
                    cached = await self.cache.get(prompt, output_schema, preferred_tier)
                except Exception as exc:
                    logger.warning("[%s] Redis cache read failed (continuing uncached): %s", self.worker_id, exc)

            if cached is not None:
                result_payload = {
                    "run_id": run_id,
                    "task_id": task_id,
                    "status": TaskStatus.COMPLETED.value,
                    "result": cached["result"],
                    "error": None,
                    "model_tier": cached["model_tier"],
                    "model_id": cached["model_id"],
                    "cache_hit": True,
                    "attempts": 0,
                    "usage": {
                        "status": "RECORDED",
                        "prompt_tokens": 0,
                        "candidates_tokens": 0,
                        "total_tokens": 0,
                        "cost_usd": 0.0,
                    },
                }
                WORKER_TASK_LATENCY_SECONDS.labels(tier=cached["model_tier"], cache_hit="true").observe(
                    time.perf_counter() - t0
                )
            else:
                exec_res = await self.router.execute(
                    prompt=prompt,
                    output_schema=output_schema,
                    preferred_tier=preferred_tier,
                    allow_escalation=allow_escalation,
                )
                if exec_res.success and use_cache:
                    try:
                        await self.cache.set(
                            prompt,
                            output_schema,
                            preferred_tier,
                            exec_res.result,
                            exec_res.model_tier,
                            exec_res.model_id,
                        )
                    except Exception as exc:
                        logger.warning("[%s] Redis cache write failed (non-fatal): %s", self.worker_id, exc)

                result_payload = {
                    "run_id": run_id,
                    "task_id": task_id,
                    "status": TaskStatus.COMPLETED.value if exec_res.success else TaskStatus.FAILED.value,
                    "result": exec_res.result,
                    "error": exec_res.error,
                    "model_tier": exec_res.model_tier,
                    "model_id": exec_res.model_id,
                    "cache_hit": False,
                    "attempts": exec_res.attempts,
                    "usage": exec_res.usage,
                }
                WORKER_TASK_LATENCY_SECONDS.labels(tier=exec_res.model_tier, cache_hit="false").observe(
                    time.perf_counter() - t0
                )

            await sqs_client.send_message(
                QueueUrl=self.broker.response_queue_url,
                MessageBody=json.dumps(result_payload, default=str),
            )
            await sqs_client.delete_message(
                QueueUrl=self.broker.task_queue_url,
                ReceiptHandle=receipt,
            )
            return True
        finally:
            hb_stop.set()
            hb_task.cancel()
            try:
                await hb_task
            except asyncio.CancelledError:
                pass

    async def poll_once(self, wait_seconds: int = 1, max_messages: int = 5) -> int:
        handled = 0
        async with self.broker.client() as sqs:
            resp = await sqs.receive_message(
                QueueUrl=self.broker.task_queue_url,
                MaxNumberOfMessages=max_messages,
                WaitTimeSeconds=wait_seconds,
            )
            for msg in resp.get("Messages", []):
                if await self.handle_message(msg, sqs):
                    handled += 1
        return handled

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        logger.info("[%s] Leviathan V2 SQS Worker polling %s", self.worker_id, self.broker.task_queue_url)
        while not stop_event.is_set():
            try:
                await self.poll_once(wait_seconds=1)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("[%s] Worker poll error (retrying): %s", self.worker_id, exc)
                await asyncio.sleep(0.5)


async def _main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = get_settings()
    broker = SQSBroker(settings)
    await broker.initialize_queues()
    redis_client = Redis.from_url(settings.redis_url, decode_responses=True)
    cache = StepCache(redis_client, ttl_sec=settings.step_cache_ttl_sec, enabled=settings.step_cache_enabled)
    router = TwoTierModelRouter(settings)
    worker = SQSWorker(broker, cache, router, settings)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await worker.run_forever(stop_event)
    finally:
        await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(_main())
