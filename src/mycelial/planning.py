"""Expand approved immutable methods; a graph is a proposal, never execution authority."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import rfc8785

from mycelial.policy import bounded_model, definition_reference
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault


def pointer_parts(pointer: str) -> tuple[str, ...]:
    """Decode RFC 6901 without accepting malformed escapes or URI fragments."""
    if pointer == "":
        return ()
    if not pointer.startswith("/") or re.search(r"~(?![01])", pointer):
        raise ServiceFault("invalid_binding", 400)
    return tuple(part.replace("~1", "/").replace("~0", "~") for part in pointer[1:].split("/"))


def validate_graph(steps: list[dict[str, Any]]) -> None:
    """Reject ambiguous graphs and undeclared dataflow before any expansion or dispatch."""
    if not 1 <= len(steps) <= 64:
        raise ServiceFault("plan_step_limit", 400)
    by_id = {step["stepId"]: step for step in steps}
    if len(by_id) != len(steps):
        raise ServiceFault("invalid_plan_graph", 400)
    for step in steps:
        validate_record("PlanStep", step)
        identifier = step["stepId"]
        if len(identifier) > 256:
            raise ServiceFault("invalid_plan_graph", 400)
        dependencies = [item["stepId"] for item in step["dependencies"]]
        if len(dependencies) != len(set(dependencies)) or not set(dependencies) <= by_id.keys():
            raise ServiceFault("invalid_plan_graph", 400)
        targets: list[tuple[str, ...]] = []
        for binding in step["inputBindings"]:
            target = pointer_parts(binding["targetPointer"])
            if any(target[: len(old)] == old or old[: len(target)] == target for old in targets):
                raise ServiceFault("overlapping_bindings", 400)
            targets.append(target)
            source = binding["source"]
            if source["kind"] != "constant":
                pointer_parts(source["pointer"])
            if source["kind"] == "step_output" and source["stepId"] not in dependencies:
                raise ServiceFault("undeclared_dataflow", 400)
    remaining = set(by_id)
    while remaining:
        ready = {
            name
            for name in remaining
            if not {dep["stepId"] for dep in by_id[name]["dependencies"]} & remaining
        }
        if not ready:
            raise ServiceFault("plan_cycle", 400)
        remaining -= ready


@dataclass(frozen=True)
class ExpandedPlan:
    """Keep subgoal barriers and their input scopes explicit in the expanded graph."""

    steps: list[dict[str, Any]]
    parents: dict[str, str]
    method_refs: list[dict[str, str]]

    def ready(self, outcomes: Mapping[str, str]) -> list[str]:
        """Only requester validation can satisfy a dependency; completion is insufficient."""
        return [
            step["stepId"]
            for step in self.steps
            if step["stepId"] not in outcomes
            and all(
                outcomes.get(dep["stepId"]) == "application"
                or (
                    dep["validationRequirement"] == "schema_only"
                    and outcomes.get(dep["stepId"]) == "schema_only"
                )
                for dep in step["dependencies"]
            )
        ]


class HierarchicalPlanner:
    """Use only caller-snapshotted activated methods, under hard graph/depth bounds.

    Conditions are an installed decision-worker adapter, never peer-supplied facts.
    Returning error/missing evidence cannot make a method applicable.
    """

    def __init__(self, methods: list[dict[str, Any]], *, max_steps: int, max_depth: int) -> None:
        """Snapshot methods and enforce the selected profile's mandatory upper bounds."""
        if (
            type(max_steps) is not int
            or type(max_depth) is not int
            or not (1 <= max_steps <= 64 and 1 <= max_depth <= 8 and len(methods) <= 64)
        ):
            raise ServiceFault("planning_limits", 400)
        self.max_steps, self.max_depth = max_steps, max_depth
        self.methods: dict[bytes, dict[str, Any]] = {}
        for value in methods:
            body = bounded_model(value)
            validate_record("PlanningMethod", body)
            if (
                type(body["preference"]) is not int
                or definition_reference(body) != body["definitionRef"]
            ):
                raise ServiceFault("invalid_request", 400)
            validate_graph(body["steps"])
            if any(
                "retainedTaskRef" in step or "retainedGoalRef" in step for step in body["steps"]
            ):
                raise ServiceFault("invalid_method_template", 400)
            key = rfc8785.dumps(body["definitionRef"])
            if key in self.methods:
                raise ServiceFault("duplicate_method", 400)
            self.methods[key] = body

    def alternatives(self, goal_type: dict[str, str]) -> list[dict[str, str]]:
        """Order alternatives by preference then immutable name, version and digest."""
        return [
            dict(method["definitionRef"])
            for method in sorted(
                (method for method in self.methods.values() if method["goalTypeRef"] == goal_type),
                key=lambda method: (
                    method["preference"],
                    *(method["definitionRef"][key] for key in ("name", "version", "sha256")),
                ),
            )
        ]

    def expand(
        self, reference: dict[str, str], *, condition: Callable[[dict[str, str]], str]
    ) -> ExpandedPlan:
        """Expand exact nested methods; prefix IDs injectively and retain subgoal barriers."""
        result: list[dict[str, Any]] = []
        parents: dict[str, str] = {}
        used: dict[bytes, dict[str, str]] = {}

        def visit(
            ref: dict[str, str],
            path: str,
            ancestors: tuple[bytes, ...],
            incoming: list[dict[str, Any]],
        ) -> list[str]:
            key = rfc8785.dumps(ref)
            if key in ancestors:
                raise ServiceFault("method_cycle", 400)
            if len(ancestors) >= self.max_depth:
                raise ServiceFault("method_depth", 400)
            body = self.methods.get(key)
            if body is None:
                raise ServiceFault("method_unavailable", 409)
            if any(condition(check) != "matched" for check in body["conditionRefs"]):
                raise ServiceFault("method_not_applicable", 409)
            used[key] = ref
            # Escape separators so user step names cannot collide with expanded paths.
            names = {
                step["stepId"]: path + step["stepId"].replace("~", "~0").replace("/", "~1")
                for step in body["steps"]
            }
            terminal = set(names.values())
            for template in body["steps"]:
                step = bounded_model(template)
                identifier = names[step["stepId"]]
                step["stepId"] = identifier
                for dep in step["dependencies"]:
                    dep["stepId"] = names[dep["stepId"]]
                    terminal.discard(dep["stepId"])
                step["dependencies"] = merge_dependencies(incoming, step["dependencies"])
                for binding in step["inputBindings"]:
                    if binding["source"]["kind"] == "step_output":
                        binding["source"]["stepId"] = names[binding["source"]["stepId"]]
                if path:
                    parents[identifier] = path[:-1]
                result.append(step)
                if len(result) > self.max_steps:
                    raise ServiceFault("plan_step_limit", 400)
                if step["kind"] == "subgoal":
                    nested = self.methods.get(rfc8785.dumps(step["methodRef"]))
                    if nested is None or nested["goalTypeRef"] != step["goalTypeRef"]:
                        raise ServiceFault("method_unavailable", 409)
                    children = visit(
                        step["methodRef"], identifier + "/", (*ancestors, key), step["dependencies"]
                    )
                    step["dependencies"] = merge_dependencies(
                        step["dependencies"],
                        [
                            {"stepId": child, "validationRequirement": "application"}
                            for child in children
                        ],
                    )
            return sorted(terminal)

        visit(reference, "", (), [])
        validate_graph(result)
        return ExpandedPlan(result, parents, list(used.values()))


def merge_dependencies(*groups: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep each edge once, taking the stronger validation requirement."""
    result: dict[str, dict[str, Any]] = {}
    for group in groups:
        for edge in group:
            old = result.get(edge["stepId"])
            if old is None or edge["validationRequirement"] == "application":
                result[edge["stepId"]] = dict(edge)
    return list(result.values())


def read_pointer(value: Any, pointer: str) -> Any:
    """Read exact retained JSON; missing evidence is an obstacle, never a null substitute."""
    try:
        for part in pointer_parts(pointer):
            if isinstance(value, list):
                if not re.fullmatch(r"0|[1-9][0-9]*", part):
                    raise ValueError
                value = value[int(part)]
            elif isinstance(value, dict):
                value = value[part]
            else:
                raise ValueError
        return value
    except KeyError, IndexError, ValueError:
        raise ServiceFault("input_evidence_missing", 409) from None


def bind_inputs(
    graph: ExpandedPlan, identifier: str, goal_input: Any, outputs: Mapping[str, Any]
) -> Any:
    """Materialise scoped bindings from permitted input and validated dependency outputs.

    Newly constructed target containers are objects. Arrays are bound as whole JSON
    values, preserving their type without guessing whether a numeric key is an index.
    Existing arrays in source values use normal RFC 6901 index semantics.
    """
    by_id = {step["stepId"]: step for step in graph.steps}
    cache: dict[str, Any] = {}

    def materialise(name: str) -> Any:
        if name in cache:
            return cache[name]
        step = by_id[name]
        local_input = materialise(graph.parents[name]) if name in graph.parents else goal_input
        result: Any = {}
        for binding in step["inputBindings"]:
            source = binding["source"]
            if source["kind"] == "constant":
                value = source["value"]
            elif source["kind"] == "goal_input":
                value = read_pointer(local_input, source["pointer"])
            else:
                if source["stepId"] not in outputs:
                    raise ServiceFault("input_evidence_missing", 409)
                value = read_pointer(outputs[source["stepId"]], source["pointer"])
            parts = pointer_parts(binding["targetPointer"])
            if not parts:
                result = value
            else:
                target = result
                for part in parts[:-1]:
                    target = target.setdefault(part, {})
                target[parts[-1]] = value
        result = bounded_model({"input": result})["input"]
        cache[name] = result
        return result

    return materialise(identifier)
