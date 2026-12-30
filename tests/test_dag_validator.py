"""Unit tests for Kahn's O(V+E) DAG validator, schema/template checks, and condition evaluator."""

import pytest

from leviathan.engine.validator import evaluate_condition, validate_workflow_dag
from leviathan.schemas import ConditionSpec, TaskSpec


def test_kahn_valid_diamond_dag_order():
    tasks = [
        TaskSpec(id="root", prompt="Start", output_schema="TechSummary"),
        TaskSpec(id="left", prompt="Left: {root.summary}", dependencies=["root"], output_schema="TechSummary"),
        TaskSpec(id="right", prompt="Right: {root.summary}", dependencies=["root"], output_schema="TechSummary"),
        TaskSpec(
            id="join",
            prompt="Join {left.summary} and {right.summary}",
            dependencies=["left", "right"],
            output_schema="ComparisonOutput",
        ),
    ]
    order = validate_workflow_dag(tasks)
    assert order[0] == "root"
    assert order[-1] == "join"
    assert set(order[1:3]) == {"left", "right"}


def test_kahn_detects_cycle():
    tasks = [
        TaskSpec(id="a", prompt="A", dependencies=["b"]),
        TaskSpec(id="b", prompt="B", dependencies=["a"]),
    ]
    with pytest.raises(ValueError, match="Cycle detected"):
        validate_workflow_dag(tasks)


def test_validator_rejects_bad_schema_field_and_undeclared_dependency():
    bad_field = [
        TaskSpec(id="a", prompt="A", output_schema="TechSummary"),
        TaskSpec(id="b", prompt="Use {a.nonexistent}", dependencies=["a"]),
    ]
    with pytest.raises(ValueError, match="unknown field 'nonexistent'"):
        validate_workflow_dag(bad_field)

    undeclared = [
        TaskSpec(id="a", prompt="A", output_schema="TechSummary"),
        TaskSpec(id="b", prompt="Use {a.summary}", dependencies=[]),
    ]
    with pytest.raises(ValueError, match="not found in declared dependencies"):
        validate_workflow_dag(undeclared)


def test_condition_validation_and_evaluation():
    bad_cond = [
        TaskSpec(id="a", prompt="A", output_schema="RiskAssessment"),
        TaskSpec(
            id="b",
            prompt="Mitigate",
            dependencies=["a"],
            condition=ConditionSpec(dependency="a", field="missing_field", operator="eq", value="HIGH"),
        ),
    ]
    with pytest.raises(ValueError, match="condition field 'missing_field'"):
        validate_workflow_dag(bad_cond)

    c_eq = ConditionSpec(dependency="a", field="risk_level", operator="eq", value="HIGH")
    c_gt = ConditionSpec(dependency="a", field="score", operator="gt", value=0.8)
    assert evaluate_condition(c_eq, {"risk_level": "HIGH", "score": 0.9}) is True
    assert evaluate_condition(c_eq, {"risk_level": "LOW", "score": 0.1}) is False
    assert evaluate_condition(c_gt, {"risk_level": "HIGH", "score": 0.9}) is True
    assert evaluate_condition(c_gt, {"risk_level": "LOW", "score": 0.2}) is False
