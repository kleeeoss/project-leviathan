"""Centralized typed configuration for Leviathan V2 Control Plane and Workers."""

from functools import lru_cache
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="development")
    node_id: str = Field(default="orchestrator-1")

    # Event-sourced PostgreSQL 16 state store
    database_url: str = Field(default="postgresql://postgres:postgres@localhost:5434/leviathan")
    db_pool_min: int = Field(default=2, ge=1, le=20)
    db_pool_max: int = Field(default=10, ge=2, le=50)

    # Redis 7 deterministic step cache
    redis_url: str = Field(default="redis://localhost:6381/0")
    step_cache_ttl_sec: int = Field(default=3600, ge=10)
    step_cache_enabled: bool = Field(default=True)

    # LocalStack SQS + DLQ broker
    localstack_endpoint: str = Field(default="http://localhost:4566")
    aws_region: str = Field(default="us-east-1")
    task_queue_name: str = Field(default="leviathan-prod-task-queue")
    dlq_queue_name: str = Field(default="leviathan-prod-task-dlq")
    response_queue_name: str = Field(default="leviathan-prod-response-queue")
    sqs_visibility_timeout: int = Field(default=20, ge=2, le=3600)
    sqs_max_receive_count: int = Field(default=3, ge=1, le=10)
    worker_heartbeat_interval_sec: float = Field(default=6.0, gt=0.2)

    # 2-Tier Cost/Quality Model Router
    llm_provider: str = Field(default="mock")
    vertex_project_id: str = Field(default="project-6d3877ae-baae-4159-a77")
    vertex_location: str = Field(default="global")
    fast_model_id: str = Field(default="gemini-3.5-flash-lite")
    strong_model_id: str = Field(default="gemini-2.5-flash")

    # FinOps pricing (USD per 1M tokens)
    fast_input_price_per_m: float = Field(default=0.30, ge=0.0)
    fast_output_price_per_m: float = Field(default=2.50, ge=0.0)
    strong_input_price_per_m: float = Field(default=1.25, ge=0.0)
    strong_output_price_per_m: float = Field(default=10.00, ge=0.0)
    default_max_budget_usd: float = Field(default=0.50, gt=0.0)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
