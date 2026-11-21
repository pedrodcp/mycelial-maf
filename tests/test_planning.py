"""Exercise the installed structured planner through its bounded proposal interface."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import UUID

import pytest
import rfc8785

from mycelial.policy import definition_reference

pytestmark = pytest.mark.acceptance("A11", "A22", "A23", "A29", "A46")


def reference(name: str) -> dict[str, str]:
    return {"name": name, "version": "1", "sha256": "a" * 64}


def step(name: str, *dependencies: str) -> dict[str, Any]:
    return {
        "stepId": name,
        "kind": "capability",
        "capabilityName": "example.compute",
        "dependencies": [
            {"stepId": other, "validationRequirement": "application"} for other in dependencies
        ],
        "inputBindings": [{"targetPointer": "", "source": {"kind": "goal_input", "pointer": ""}}],
    }


def method(name: str, steps: list[dict[str, Any]], preference: int = 0) -> dict[str, Any]:
    body: dict[str, Any] = {
        "definitionRef": reference(name),
        "goalTypeRef": reference("goal"),
        "conditionRefs": [],
        "preference": preference,
        "steps": steps,
    }
    body["definitionRef"] = definition_reference(body)
    return body


def test_planner_orders_approved_alternatives_and_preserves_parallel_dependencies() -> None:
    from mycelial.planning import HierarchicalPlanner

    preferred = method("first", [step("a"), step("b"), step("join", "a", "b")])
    other = method("other", [step("unused")], 10)
    planner = HierarchicalPlanner([other, preferred], max_steps=64, max_depth=8)
    assert planner.alternatives(reference("goal")) == [
        preferred["definitionRef"],
        other["definitionRef"],
    ]
    graph = planner.expand(preferred["definitionRef"], condition=lambda _: "matched")
    assert [item["stepId"] for item in graph.steps] == ["a", "b", "join"]
    assert graph.ready({}) == ["a", "b"]
    assert graph.ready({"a": "application", "b": "unverified"}) == []
    assert graph.ready({"a": "application", "b": "application"}) == ["join"]


def test_hierarchy_keeps_scoped_inputs_and_requires_subgoal_validation() -> None:
    from mycelial.planning import HierarchicalPlanner, bind_inputs

    nested = method("nested", [step("compute")])
    nested["goalTypeRef"] = reference("child")
    nested["definitionRef"] = definition_reference(nested)
    wrapper = {
        "stepId": "child",
        "kind": "subgoal",
        "goalTypeRef": reference("child"),
        "methodRef": nested["definitionRef"],
        "dependencies": [],
        "inputBindings": [
            {"targetPointer": "/number", "source": {"kind": "goal_input", "pointer": "/value"}}
        ],
    }
    root = method("root", [wrapper, step("after", "child")])
    graph = HierarchicalPlanner([root, nested], max_steps=64, max_depth=8).expand(
        root["definitionRef"], condition=lambda _: "matched"
    )
    assert graph.ready({}) == ["child/compute"]
    assert bind_inputs(graph, "child/compute", {"value": 42}, {}) == {"number": 42}
    assert graph.ready({"child/compute": "application"}) == ["child"]
    assert graph.ready({"child/compute": "application", "child": "unverified"}) == []


def test_capture_reconstructs_an_ordered_subgoal_check_set_from_bounded_facts() -> None:
    from mycelial.services.recovery_goal_accounting_types import PlanCheckAccountingFacts

    references = [reference(f"private-check-{index}") for index in range(129)]
    facts = PlanCheckAccountingFacts(
        stepSha256="1" * 64,
        invocationId="df318219-f381-45b4-9731-f88ce6809901",
        checkCount=len(references),
        checkRefsSha256=hashlib.sha256(rfc8785.dumps(references)).hexdigest(),
        inputSha256="2" * 64,
        startedAt="2026-11-21T10:00:00Z",
        completeBy="2026-11-21T10:00:02Z",
        state="checking",
    )
    encoded = facts.model_dump_json()
    restored = PlanCheckAccountingFacts.model_validate_json(encoded)
    ids = restored.invocation_ids()
    assert ids[0] == "b62057e8-4630-4115-970d-6be1fead6ba0"
    assert ids == facts.invocation_ids()
    assert len(ids) == len(set(ids)) == 129
    assert facts.invocationId not in ids
    assert all(UUID(value).version == 4 for value in ids)
    assert "private-check" not in encoded and len(encoded.encode()) < 512
    reversed_digest = hashlib.sha256(rfc8785.dumps(references[::-1])).hexdigest()
    assert facts.model_copy(update={"checkRefsSha256": reversed_digest}).invocation_ids() != ids


@pytest.mark.parametrize("fault", ["duplicate", "cycle", "overlap", "missing_edge", "escape"])
def test_invalid_dataflow_is_rejected_before_any_condition_execution(fault: str) -> None:
    from mycelial.planning import HierarchicalPlanner
    from mycelial.services.settings import ServiceFault

    steps = [step("a"), step("b", "a")]
    if fault == "duplicate":
        steps.append(step("a"))
    elif fault == "cycle":
        steps[0]["dependencies"] = [{"stepId": "b", "validationRequirement": "application"}]
    elif fault == "overlap":
        steps[1]["inputBindings"].append(
            {"targetPointer": "/x", "source": {"kind": "constant", "value": 1}}
        )
    elif fault == "missing_edge":
        steps[0]["inputBindings"][0]["source"] = {
            "kind": "step_output",
            "stepId": "b",
            "pointer": "",
        }
    else:
        steps[0]["inputBindings"][0]["targetPointer"] = "/bad~2escape"
    with pytest.raises(ServiceFault):
        HierarchicalPlanner([method("bad", steps)], max_steps=64, max_depth=8)


def test_method_depth_and_step_limits_fail_closed_and_conditions_need_evidence() -> None:
    from mycelial.planning import HierarchicalPlanner
    from mycelial.services.settings import ServiceFault

    body = method("bounded", [step("a"), step("b")])
    with pytest.raises(ServiceFault, match="plan_step_limit"):
        HierarchicalPlanner([body], max_steps=1, max_depth=1).expand(
            body["definitionRef"], condition=lambda _: "matched"
        )
    nested = method("nested-bound", [step("leaf")])
    outer = method(
        "outer-bound",
        [
            {
                "stepId": "nested",
                "kind": "subgoal",
                "goalTypeRef": reference("goal"),
                "methodRef": nested["definitionRef"],
                "dependencies": [],
                "inputBindings": [],
            }
        ],
    )
    with pytest.raises(ServiceFault, match="method_depth"):
        HierarchicalPlanner([outer, nested], max_steps=64, max_depth=1).expand(
            outer["definitionRef"], condition=lambda _: "matched"
        )
    body["conditionRefs"] = [reference("observation-required")]
    body["definitionRef"] = definition_reference(body)
    for outcome in ("not_matched", "error"):

        def condition(_: dict[str, str], outcome: str = outcome) -> str:
            return outcome

        with pytest.raises(ServiceFault, match="method_not_applicable"):
            HierarchicalPlanner([body], max_steps=64, max_depth=8).expand(
                body["definitionRef"], condition=condition
            )
