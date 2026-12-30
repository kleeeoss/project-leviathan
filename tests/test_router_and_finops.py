"""Unit tests for 2-Tier Fast->Strong model escalation, FinOps accounting, and step cache keys."""

import pytest

from leviathan.config import Settings
from leviathan.worker.cache import compute_step_cache_key
from leviathan.worker.router import (
    DeterministicMockBackend,
    RawLLMResponse,
    TwoTierModelRouter,
)


@pytest.mark.asyncio
async def test_two_tier_router_escalates_fast_to_strong_and_accumulates_finops():
    settings = Settings(llm_provider="mock", fast_model_id="gemini-3.5-flash-lite", strong_model_id="gemini-2.5-flash")
    backend = DeterministicMockBackend(latency_sec=0.0)
    router = TwoTierModelRouter(settings, backend=backend, retry_backoff_base=0.01)

    res = await router.execute(
        prompt="Summarize AWS SQS [SIMULATE_FAST_SCHEMA_FAIL]",
        output_schema="TechSummary",
        preferred_tier="fast",
        allow_escalation=True,
    )
    assert res.success is True
    assert res.model_tier == "strong"
    assert res.model_id == "gemini-2.5-flash"
    assert res.attempts == 3  # 2 fast failures + 1 strong success
    assert res.usage["status"] == "RECORDED"
    # Tokens from BOTH failed fast attempts (2 * 120) + strong attempt (150) must be accumulated
    assert res.usage["prompt_tokens"] == 390
    assert res.usage["cost_usd"] > 0.0


@pytest.mark.asyncio
async def test_router_reports_unknown_when_usage_metadata_missing():
    class MissingUsageBackend:
        async def generate(self, model_id, tier, prompt, schema_name):
            return RawLLMResponse(text="plain text ok", prompt_tokens=None, candidates_tokens=None, total_tokens=None)

    settings = Settings(llm_provider="mock")
    router = TwoTierModelRouter(settings, backend=MissingUsageBackend(), retry_backoff_base=0.01)
    res = await router.execute(prompt="hello", output_schema=None)
    assert res.success is True
    assert res.usage["status"] == "UNKNOWN"
    assert res.usage["cost_usd"] is None


def test_step_cache_key_determinism_and_isolation():
    k1 = compute_step_cache_key("Summarize SQS", "TechSummary", "fast")
    k2 = compute_step_cache_key("Summarize SQS", "TechSummary", "fast")
    k3 = compute_step_cache_key("Summarize SQS", "TechSummary", "strong")
    k4 = compute_step_cache_key("Summarize SQS", "DecisionOutput", "fast")
    assert k1 == k2
    assert k1 != k3
    assert k1 != k4
