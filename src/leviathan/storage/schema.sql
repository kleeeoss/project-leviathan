-- Leviathan V2 Event-Sourced PostgreSQL 16 Schema
-- Guarantees crash-resilient durable DAG execution and zero duplicate LLM billing on restart.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS workflow_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'RUNNING',
    max_budget_usd DOUBLE PRECISION NOT NULL DEFAULT 0.50,
    spec_json JSONB NOT NULL,
    total_prompt_tokens BIGINT NOT NULL DEFAULT 0,
    total_candidates_tokens BIGINT NOT NULL DEFAULT 0,
    total_tokens BIGINT NOT NULL DEFAULT 0,
    total_cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    has_unknown_usage BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_runs_status ON workflow_runs (status, updated_at DESC);

CREATE TABLE IF NOT EXISTS task_states (
    run_id UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    dependencies JSONB NOT NULL DEFAULT '[]'::jsonb,
    output_schema TEXT,
    requires_approval BOOLEAN NOT NULL DEFAULT FALSE,
    condition_json JSONB,
    preferred_tier TEXT NOT NULL DEFAULT 'fast',
    allow_escalation BOOLEAN NOT NULL DEFAULT TRUE,
    use_cache BOOLEAN NOT NULL DEFAULT TRUE,
    prompt_template TEXT NOT NULL,
    result_json JSONB,
    error_text TEXT,
    model_tier TEXT,
    model_id TEXT,
    cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
    usage_json JSONB,
    attempts INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, task_id)
);

CREATE INDEX IF NOT EXISTS idx_task_states_run_status ON task_states (run_id, status);

-- Append-only event log for auditability, SSE streaming, and deterministic crash replay
CREATE TABLE IF NOT EXISTS workflow_events (
    seq BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    task_id TEXT,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_workflow_events_run_seq ON workflow_events (run_id, seq ASC);
