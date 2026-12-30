"""Pydantic V2 structured output contracts and Workflow Control Plane API schemas."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Type
from uuid import UUID

from pydantic import BaseModel, Field


# ============================================================
# Structured LLM Output Contracts (SCHEMA_REGISTRY)
# ============================================================

class TechSummary(BaseModel):
    service_name: str = Field(description="Official name of the service or technology")
    summary: str = Field(description="Concise 2-sentence architectural summary")
    key_characteristics: List[str] = Field(default_factory=list, description="Key architectural traits")


class ComparisonOutput(BaseModel):
    comparison_summary: str = Field(description="Comparative analysis of the technologies")
    key_differences: List[str] = Field(default_factory=list, description="Key operational differences")
    recommendation: str = Field(description="Concluding recommendation")


class RiskAssessment(BaseModel):
    risk_level: str = Field(description="Risk classification: LOW, MEDIUM, or HIGH")
    score: float = Field(ge=0.0, le=1.0, description="Normalized risk probability [0.0, 1.0]")
    rationale: str = Field(description="Brief technical rationale for the classification")


class DecisionOutput(BaseModel):
    action: str = Field(description="Recommended action: PROCEED, MITIGATE, or ESCALATE")
    summary: str = Field(description="Executive summary of the decision")


SCHEMA_REGISTRY: Dict[str, Type[BaseModel]] = {
    "TechSummary": TechSummary,
    "ComparisonOutput": ComparisonOutput,
    "RiskAssessment": RiskAssessment,
    "DecisionOutput": DecisionOutput,
}


# ============================================================
# Workflow / Task State Enums & API Payloads
# ============================================================

class RunStatus(str, Enum):
    RUNNING = "RUNNING"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    BUDGET_HALTED = "BUDGET_HALTED"


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    SKIPPED = "SKIPPED"
    BUDGET_HALTED = "BUDGET_HALTED"


TERMINAL_TASK_STATUSES = frozenset({
    TaskStatus.COMPLETED,
    TaskStatus.FAILED,
    TaskStatus.CANCELLED,
    TaskStatus.SKIPPED,
    TaskStatus.BUDGET_HALTED,
})


class ConditionSpec(BaseModel):
    """Conditional branch predicate evaluated against an upstream structured output field."""
    dependency: str = Field(min_length=1)
    field: str = Field(min_length=1)
    operator: str = Field(pattern="^(eq|ne|gt|gte|lt|lte|contains)$")
    value: Any


class TaskSpec(BaseModel):
    id: str = Field(min_length=1, max_length=64, pattern=r"^[a-zA-Z0-9_-]+$")
    prompt: str = Field(min_length=1, max_length=20_000)
    dependencies: List[str] = Field(default_factory=list)
    output_schema: Optional[str] = Field(default=None)
    requires_approval: bool = Field(default=False)
    condition: Optional[ConditionSpec] = Field(default=None)
    preferred_tier: str = Field(default="fast", pattern="^(fast|strong)$")
    allow_escalation: bool = Field(default=True)
    use_cache: bool = Field(default=True)


class WorkflowSubmitRequest(BaseModel):
    name: str = Field(default="Untitled Workflow", min_length=1, max_length=128)
    max_budget_usd: float = Field(default=0.50, gt=0.0, le=1000.0)
    tasks: List[TaskSpec] = Field(min_length=1, max_length=100)


class ApprovalRequest(BaseModel):
    actor: str = Field(default="operator", min_length=1, max_length=64)
    comment: str = Field(default="", max_length=500)


class TaskStateResponse(BaseModel):
    task_id: str
    status: TaskStatus
    dependencies: List[str]
    output_schema: Optional[str]
    requires_approval: bool
    result: Optional[Any] = None
    error: Optional[str] = None
    model_tier: Optional[str] = None
    model_id: Optional[str] = None
    cache_hit: bool = False
    usage: Optional[Dict[str, Any]] = None
    attempts: int = 0


class RunDetailResponse(BaseModel):
    run_id: UUID
    name: str
    status: RunStatus
    max_budget_usd: float
    total_prompt_tokens: int
    total_candidates_tokens: int
    total_tokens: int
    total_cost_usd: float
    has_unknown_usage: bool
    created_at: datetime
    updated_at: datetime
    tasks: List[TaskStateResponse]
