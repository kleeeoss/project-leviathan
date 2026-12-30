"""
2-Tier Cost/Quality Model Router & FinOps Token Meter.

Executes tasks on Fast Tier (`gemini-3.5-flash-lite`) first for minimal cost/latency.
Automatically escalates to Strong Tier (`gemini-2.5-flash`) if Pydantic V2 structured
validation fails or quality checks reject the fast-tier output, accumulating exact
per-tier FinOps token & USD spend across every retry attempt.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional

from leviathan.config import Settings
from leviathan.schemas import SCHEMA_REGISTRY

logger = logging.getLogger("leviathan.worker.router")


@dataclass
class RawLLMResponse:
    text: str
    prompt_tokens: Optional[int]
    candidates_tokens: Optional[int]
    total_tokens: Optional[int]


@dataclass
class RoutedExecutionResult:
    success: bool
    result: Any
    error: Optional[str]
    model_tier: str
    model_id: str
    attempts: int
    usage: Dict[str, Any]


def calculate_tier_cost(
    prompt_tokens: Optional[int],
    candidates_tokens: Optional[int],
    tier: str,
    settings: Settings,
) -> Optional[float]:
    if prompt_tokens is None or candidates_tokens is None:
        return None
    if tier == "strong":
        in_rate = settings.strong_input_price_per_m
        out_rate = settings.strong_output_price_per_m
    else:
        in_rate = settings.fast_input_price_per_m
        out_rate = settings.fast_output_price_per_m
    cost = (prompt_tokens / 1_000_000.0) * in_rate + (candidates_tokens / 1_000_000.0) * out_rate
    return round(cost, 6)


class DeterministicMockBackend:
    """
    Hermetic LLM backend for unit/chaos tests and offline demos.
    Supports special prompt directives for deterministic testing:
      - `[SIMULATE_FAST_SCHEMA_FAIL]` -> returns invalid JSON on fast tier, valid on strong tier (tests escalation!)
      - `[SIMULATE_HIGH_RISK]` -> returns RiskAssessment with risk_level="HIGH", score=0.92
      - `[SIMULATE_LOW_RISK]` -> returns RiskAssessment with risk_level="LOW", score=0.12
      - `[SIMULATE_EXPENSIVE]` -> reports high token usage to test FinOps budget circuit breaker
      - `[SIMULATE_TERMINAL_ERROR]` -> fails all retries terminally (tests BFS cascade cancellation)
    """

    def __init__(self, latency_sec: float = 0.02) -> None:
        self.latency_sec = latency_sec
        self.call_count = 0

    async def generate(self, model_id: str, tier: str, prompt: str, schema_name: Optional[str]) -> RawLLMResponse:
        self.call_count += 1
        if self.latency_sec > 0:
            await asyncio.sleep(self.latency_sec)

        if "[SIMULATE_TERMINAL_ERROR]" in prompt:
            raise RuntimeError("Simulated permanent upstream LLM rejection")

        if "[SIMULATE_FAST_SCHEMA_FAIL]" in prompt and tier == "fast":
            return RawLLMResponse(text="{not-valid-json", prompt_tokens=120, candidates_tokens=40, total_tokens=160)

        p_tok = 250_000 if "[SIMULATE_EXPENSIVE]" in prompt else 150
        c_tok = 100_000 if "[SIMULATE_EXPENSIVE]" in prompt else 80

        if schema_name == "TechSummary":
            obj = {
                "service_name": "Cloud Service",
                "summary": f"Deterministic architectural summary generated via {tier} tier for prompt hash.",
                "key_characteristics": ["distributed", "fault-tolerant", "cloud-native"],
            }
            text = json.dumps(obj)
        elif schema_name == "ComparisonOutput":
            obj = {
                "comparison_summary": "Both architectures provide serverless scaling with distinct isolation boundaries.",
                "key_differences": ["cold start profile", "IAM integration"],
                "recommendation": "Use event-driven SQS workers for durable pipelines.",
            }
            text = json.dumps(obj)
        elif schema_name == "RiskAssessment":
            high = "[SIMULATE_HIGH_RISK]" in prompt
            obj = {
                "risk_level": "HIGH" if high else "LOW",
                "score": 0.92 if high else 0.12,
                "rationale": "Automated policy check based on workflow telemetry.",
            }
            text = json.dumps(obj)
        elif schema_name == "DecisionOutput":
            obj = {
                "action": "MITIGATE" if "HIGH" in prompt else "PROCEED",
                "summary": f"Decision finalized on {tier} tier.",
            }
            text = json.dumps(obj)
        else:
            text = f"Completed task on {tier} tier ({model_id})."

        return RawLLMResponse(text=text, prompt_tokens=p_tok, candidates_tokens=c_tok, total_tokens=p_tok + c_tok)


class VertexAIBackend:
    """Google Cloud Vertex AI ADC backend supporting fast and strong Gemini models."""

    def __init__(self, project_id: str, location: str = "global") -> None:
        self._project_id = project_id
        self._location = location
        self._client = None

    def _get_client(self):
        if self._client is None:
            from google import genai

            self._client = genai.Client(
                vertexai=True,
                project=self._project_id,
                location=self._location,
            )
        return self._client

    async def generate(self, model_id: str, tier: str, prompt: str, schema_name: Optional[str]) -> RawLLMResponse:
        from google.genai import types

        client = self._get_client()
        schema_cls = SCHEMA_REGISTRY.get(schema_name) if schema_name else None
        cfg_kwargs: Dict[str, Any] = {"temperature": 0.2}
        if schema_cls is not None:
            cfg_kwargs["response_mime_type"] = "application/json"
            cfg_kwargs["response_schema"] = schema_cls

        resp = await asyncio.wait_for(
            client.aio.models.generate_content(
                model=model_id,
                contents=prompt,
                config=types.GenerateContentConfig(**cfg_kwargs),
            ),
            timeout=25.0,
        )
        um = getattr(resp, "usage_metadata", None)
        if um is not None:
            p_tok = int(getattr(um, "prompt_token_count", 0) or 0)
            c_tok = int(getattr(um, "candidates_token_count", 0) or 0)
            t_tok = int(getattr(um, "total_token_count", 0) or (p_tok + c_tok))
        else:
            p_tok = c_tok = t_tok = None
        return RawLLMResponse(
            text=(resp.text or "").strip(),
            prompt_tokens=p_tok,
            candidates_tokens=c_tok,
            total_tokens=t_tok,
        )


class TwoTierModelRouter:
    """
    Executes structured LLM steps with:
      - Cumulative token & USD cost accumulation across retries and tier escalations
      - Automatic Fast -> Strong tier escalation on Pydantic validation failure
      - Exponential backoff with additive uniform jitter
      - Honest UNKNOWN usage reporting whenever upstream metadata is absent
    """

    def __init__(
        self,
        settings: Settings,
        backend: Any = None,
        retry_backoff_base: float = 0.25,
    ) -> None:
        self._settings = settings
        self._backoff_base = retry_backoff_base
        if backend is not None:
            self._backend = backend
        elif settings.llm_provider.lower() == "vertex":
            self._backend = VertexAIBackend(settings.vertex_project_id, settings.vertex_location)
        else:
            self._backend = DeterministicMockBackend()

    async def execute(
        self,
        prompt: str,
        output_schema: Optional[str],
        preferred_tier: str = "fast",
        allow_escalation: bool = True,
    ) -> RoutedExecutionResult:
        schema_cls = SCHEMA_REGISTRY.get(output_schema) if output_schema else None
        plan: list[tuple[str, str]] = []
        if preferred_tier == "strong":
            plan.append(("strong", self._settings.strong_model_id))
            plan.append(("strong", self._settings.strong_model_id))
        else:
            plan.append(("fast", self._settings.fast_model_id))
            plan.append(("fast", self._settings.fast_model_id))
            if allow_escalation:
                plan.append(("strong", self._settings.strong_model_id))

        cum_prompt = 0
        cum_cand = 0
        cum_total = 0
        cum_cost = 0.0
        usage_unknown = False
        last_error: Optional[str] = None
        last_tier = preferred_tier
        last_model = self._settings.fast_model_id if preferred_tier == "fast" else self._settings.strong_model_id

        for idx, (tier, model_id) in enumerate(plan, start=1):
            last_tier = tier
            last_model = model_id
            try:
                raw = await self._backend.generate(model_id, tier, prompt, output_schema)
                if raw.prompt_tokens is None or raw.candidates_tokens is None:
                    usage_unknown = True
                else:
                    cum_prompt += raw.prompt_tokens
                    cum_cand += raw.candidates_tokens
                    cum_total += raw.total_tokens or (raw.prompt_tokens + raw.candidates_tokens)
                    step_cost = calculate_tier_cost(raw.prompt_tokens, raw.candidates_tokens, tier, self._settings) or 0.0
                    cum_cost += step_cost

                if schema_cls is not None:
                    validated = schema_cls.model_validate_json(raw.text)
                    parsed_result: Any = validated.model_dump()
                else:
                    parsed_result = raw.text

                usage_payload = self._build_usage(usage_unknown, cum_prompt, cum_cand, cum_total, cum_cost)
                return RoutedExecutionResult(
                    success=True,
                    result=parsed_result,
                    error=None,
                    model_tier=tier,
                    model_id=model_id,
                    attempts=idx,
                    usage=usage_payload,
                )
            except Exception as exc:
                last_error = str(exc)
                logger.warning("Tier '%s' (%s) attempt %d/%d failed: %s", tier, model_id, idx, len(plan), exc)
                if idx < len(plan):
                    await asyncio.sleep((self._backoff_base * (2 ** (idx - 1))) + random.uniform(0.01, 0.05))

        usage_payload = self._build_usage(
            usage_unknown or cum_total == 0,
            cum_prompt,
            cum_cand,
            cum_total,
            cum_cost,
        )
        return RoutedExecutionResult(
            success=False,
            result=None,
            error=last_error or "Exhausted model routing retries",
            model_tier=last_tier,
            model_id=last_model,
            attempts=len(plan),
            usage=usage_payload,
        )

    @staticmethod
    def _build_usage(
        unknown: bool,
        prompt_tokens: int,
        cand_tokens: int,
        total_tokens: int,
        cost_usd: float,
    ) -> Dict[str, Any]:
        if unknown:
            return {
                "status": "UNKNOWN",
                "prompt_tokens": None,
                "candidates_tokens": None,
                "total_tokens": None,
                "cost_usd": None,
            }
        return {
            "status": "RECORDED",
            "prompt_tokens": prompt_tokens,
            "candidates_tokens": cand_tokens,
            "total_tokens": total_tokens,
            "cost_usd": round(cost_usd, 6),
        }
