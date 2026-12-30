"""Kahn's O(V+E) DAG Validator, Pre-Flight Template/Schema Checker, and Conditional Evaluator."""

from __future__ import annotations

import collections
import json
import string
from typing import Any, Dict, List

from leviathan.schemas import ConditionSpec, SCHEMA_REGISTRY, TaskSpec


class ResultWrapper(dict):
    """Supports attribute dot-notation in prompt templates (e.g. `{fetch_aws.summary}`)."""

    def __getattr__(self, name: str) -> Any:
        if name in self:
            val = self[name]
            if isinstance(val, dict) and not isinstance(val, ResultWrapper):
                return ResultWrapper(val)
            return val
        raise AttributeError(f"Field '{name}' not found in task result.")

    def __str__(self) -> str:
        if "summary" in self:
            return str(self["summary"])
        return json.dumps(self)


def validate_workflow_dag(tasks: List[TaskSpec]) -> List[str]:
    """
    Validates:
      1. Unique task IDs and known output schemas in SCHEMA_REGISTRY.
      2. All dependencies exist.
      3. Prompt template variables `{dep}` / `{dep.field}` exist in declared dependencies & schemas.
      4. Conditional predicates reference declared dependencies & valid schema fields.
      5. Acyclicity via Kahn's algorithm in O(V + E) using collections.deque.
    Returns topological ordering of task IDs; raises ValueError on any violation.
    """
    nodes: Dict[str, TaskSpec] = {}
    for t in tasks:
        if t.id in nodes:
            raise ValueError(f"Duplicate task_id '{t.id}' in workflow")
        nodes[t.id] = t

    formatter = string.Formatter()
    for task_id, node in nodes.items():
        if node.output_schema and node.output_schema not in SCHEMA_REGISTRY:
            raise ValueError(f"Task '{task_id}' specifies unknown output_schema '{node.output_schema}'")

        for dep in node.dependencies:
            if dep not in nodes:
                raise ValueError(f"Task '{task_id}' depends on unknown task '{dep}'")

        if node.condition is not None:
            cond = node.condition
            if cond.dependency not in node.dependencies:
                raise ValueError(
                    f"Task '{task_id}' condition references '{cond.dependency}', "
                    f"which is not in declared dependencies {node.dependencies}"
                )
            dep_node = nodes[cond.dependency]
            if dep_node.output_schema:
                schema_cls = SCHEMA_REGISTRY[dep_node.output_schema]
                if cond.field not in schema_cls.model_fields:
                    raise ValueError(
                        f"Task '{task_id}' condition field '{cond.field}' does not exist in "
                        f"schema '{dep_node.output_schema}'"
                    )

        for _, field_name, _, _ in formatter.parse(node.prompt):
            if field_name is None or field_name == "":
                continue
            base_dep = field_name.split(".")[0]
            if base_dep not in node.dependencies:
                raise ValueError(
                    f"Task '{task_id}' prompt template variable '{field_name}' "
                    f"not found in declared dependencies: {node.dependencies}"
                )
            if "." in field_name:
                attr = field_name.split(".")[1]
                dep_node = nodes[base_dep]
                if not dep_node.output_schema:
                    raise ValueError(
                        f"Task '{task_id}' references '{field_name}' but dependency "
                        f"'{base_dep}' has no output_schema"
                    )
                schema_cls = SCHEMA_REGISTRY[dep_node.output_schema]
                if attr not in schema_cls.model_fields:
                    raise ValueError(
                        f"Task '{task_id}' template variable '{field_name}' references unknown "
                        f"field '{attr}' on schema '{dep_node.output_schema}'"
                    )

    # Kahn's Algorithm O(V + E)
    in_degree = {tid: len(node.dependencies) for tid, node in nodes.items()}
    adj: Dict[str, List[str]] = collections.defaultdict(list)
    for tid, node in nodes.items():
        for dep in node.dependencies:
            adj[dep].append(tid)

    queue = collections.deque(tid for tid, deg in in_degree.items() if deg == 0)
    topo_order: List[str] = []
    while queue:
        curr = queue.popleft()
        topo_order.append(curr)
        for nxt in adj[curr]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(topo_order) != len(nodes):
        raise ValueError("Cycle detected in workflow DAG")
    return topo_order


def evaluate_condition(condition: ConditionSpec, upstream_result: Any) -> bool:
    """Evaluate a declarative conditional branch predicate against an upstream task's output."""
    if not isinstance(upstream_result, dict) or condition.field not in upstream_result:
        return False
    lhs = upstream_result[condition.field]
    rhs = condition.value
    op = condition.operator
    if op == "eq":
        return lhs == rhs
    if op == "ne":
        return lhs != rhs
    if op == "gt":
        return float(lhs) > float(rhs)
    if op == "gte":
        return float(lhs) >= float(rhs)
    if op == "lt":
        return float(lhs) < float(rhs)
    if op == "lte":
        return float(lhs) <= float(rhs)
    if op == "contains":
        return str(rhs).lower() in str(lhs).lower()
    return False
