"""Async LocalStack AWS SQS manager with Dead-Letter Queue RedrivePolicy and visibility heartbeats."""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, List

import aioboto3

from leviathan.config import Settings

logger = logging.getLogger("leviathan.broker.sqs")


class SQSBroker:
    """
    Manages the SQS Task Queue (with RedrivePolicy -> DLQ), Dead-Letter Queue,
    and Response Queue via `aioboto3`.
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self.session = aioboto3.Session(
            aws_access_key_id="mock_key",
            aws_secret_access_key="mock_secret",
            region_name=settings.aws_region,
        )
        self.task_queue_url: str = ""
        self.dlq_queue_url: str = ""
        self.response_queue_url: str = ""

    def client(self):
        return self.session.client("sqs", endpoint_url=self._settings.localstack_endpoint)

    async def initialize_queues(self) -> None:
        """Idempotently bind or provision Task Queue + DLQ (RedrivePolicy) + Response Queue."""
        async with self.client() as sqs:
            dlq = await sqs.create_queue(QueueName=self._settings.dlq_queue_name)
            self.dlq_queue_url = dlq["QueueUrl"]
            dlq_attrs = await sqs.get_queue_attributes(
                QueueUrl=self.dlq_queue_url,
                AttributeNames=["QueueArn"],
            )
            dlq_arn = dlq_attrs["Attributes"]["QueueArn"]

            redrive_policy = json.dumps({
                "deadLetterTargetArn": dlq_arn,
                "maxReceiveCount": str(self._settings.sqs_max_receive_count),
            })
            task_q = await sqs.create_queue(
                QueueName=self._settings.task_queue_name,
                Attributes={
                    "VisibilityTimeout": str(self._settings.sqs_visibility_timeout),
                    "RedrivePolicy": redrive_policy,
                },
            )
            self.task_queue_url = task_q["QueueUrl"]
            # Enforce attributes idempotently even when the queue already existed
            await sqs.set_queue_attributes(
                QueueUrl=self.task_queue_url,
                Attributes={
                    "VisibilityTimeout": str(self._settings.sqs_visibility_timeout),
                    "RedrivePolicy": redrive_policy,
                },
            )

            resp_q = await sqs.create_queue(
                QueueName=self._settings.response_queue_name,
                Attributes={"VisibilityTimeout": str(self._settings.sqs_visibility_timeout)},
            )
            self.response_queue_url = resp_q["QueueUrl"]
            logger.info(
                "SQS queues initialized (task=%s, dlq=%s, response=%s, maxReceiveCount=%d)",
                self.task_queue_url,
                self.dlq_queue_url,
                self.response_queue_url,
                self._settings.sqs_max_receive_count,
            )

    async def ping(self) -> bool:
        async with self.client() as sqs:
            await sqs.list_queues(MaxResults=5)
            return True

    async def send_task(self, payload: Dict[str, Any]) -> str:
        async with self.client() as sqs:
            resp = await sqs.send_message(
                QueueUrl=self.task_queue_url,
                MessageBody=json.dumps(payload, default=str),
            )
            return str(resp["MessageId"])

    async def send_response(self, payload: Dict[str, Any]) -> str:
        async with self.client() as sqs:
            resp = await sqs.send_message(
                QueueUrl=self.response_queue_url,
                MessageBody=json.dumps(payload, default=str),
            )
            return str(resp["MessageId"])

    async def inspect_dlq(self, max_messages: int = 10) -> List[Dict[str, Any]]:
        """Peek messages currently sitting in the Dead-Letter Queue (zero-visibility peek)."""
        async with self.client() as sqs:
            attrs = await sqs.get_queue_attributes(
                QueueUrl=self.dlq_queue_url,
                AttributeNames=["ApproximateNumberOfMessages"],
            )
            approx = int(attrs["Attributes"].get("ApproximateNumberOfMessages", "0"))
            resp = await sqs.receive_message(
                QueueUrl=self.dlq_queue_url,
                MaxNumberOfMessages=min(max_messages, 10),
                VisibilityTimeout=0,
                WaitTimeSeconds=0,
            )
            messages = []
            for m in resp.get("Messages", []):
                try:
                    parsed = json.loads(m["Body"])
                except json.JSONDecodeError:
                    parsed = {"raw": m["Body"]}
                messages.append({
                    "message_id": m["MessageId"],
                    "body": parsed,
                })
            return [{"approximate_depth": approx, "sample": messages}]

    async def redrive_dlq(self, max_messages: int = 10) -> int:
        """Move poison/exhausted messages from DLQ back onto the primary Task Queue for replay."""
        moved = 0
        async with self.client() as sqs:
            while moved < max_messages:
                resp = await sqs.receive_message(
                    QueueUrl=self.dlq_queue_url,
                    MaxNumberOfMessages=min(10, max_messages - moved),
                    VisibilityTimeout=10,
                    WaitTimeSeconds=0,
                )
                batch = resp.get("Messages", [])
                if not batch:
                    break
                for m in batch:
                    await sqs.send_message(
                        QueueUrl=self.task_queue_url,
                        MessageBody=m["Body"],
                    )
                    await sqs.delete_message(
                        QueueUrl=self.dlq_queue_url,
                        ReceiptHandle=m["ReceiptHandle"],
                    )
                    moved += 1
        return moved
