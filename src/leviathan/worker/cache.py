"""Deterministic Redis Step Cache for $0.00 / sub-5ms workflow replay."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Optional

from redis.asyncio import Redis


def compute_step_cache_key(
    resolved_prompt: str,
    output_schema: Optional[str],
    preferred_tier: str,
) -> str:
    raw = json.dumps(
        {"p": resolved_prompt, "s": output_schema or "", "t": preferred_tier},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    return f"leviathan:stepcache:{digest}"


class StepCache:
    """Caches validated task outputs in Redis to eliminate redundant LLM calls on replay."""

    def __init__(self, redis_client: Redis, ttl_sec: int = 3600, enabled: bool = True) -> None:
        self._redis = redis_client
        self._ttl = ttl_sec
        self._enabled = enabled

    async def get(
        self,
        resolved_prompt: str,
        output_schema: Optional[str],
        preferred_tier: str,
    ) -> Optional[dict[str, Any]]:
        if not self._enabled:
            return None
        key = compute_step_cache_key(resolved_prompt, output_schema, preferred_tier)
        raw = await self._redis.get(key)
        if not raw:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None

    async def set(
        self,
        resolved_prompt: str,
        output_schema: Optional[str],
        preferred_tier: str,
        result: Any,
        model_tier: str,
        model_id: str,
    ) -> None:
        if not self._enabled:
            return
        key = compute_step_cache_key(resolved_prompt, output_schema, preferred_tier)
        payload = json.dumps(
            {"result": result, "model_tier": model_tier, "model_id": model_id},
            default=str,
        )
        await self._redis.set(key, payload, ex=self._ttl)
