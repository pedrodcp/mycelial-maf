"""Verify the reference goal's installed satisfaction check at its job boundary."""

from pathlib import Path

import pytest

from mycelial.decisions import DecisionRunner
from mycelial.services.worker_catalog import WorkerCatalog
from tests.test_decisions import job

pytestmark = [
    pytest.mark.acceptance("A10", "A14", "A83"),
    pytest.mark.usefixtures("generous_decision_budget"),
]


@pytest.mark.parametrize(
    ("facts", "expected"),
    [
        ({"profile.csv": True, "checksum.bytes": True}, "matched"),
        ({"profile.csv": True, "checksum.bytes": False}, "not_matched"),
        ({"profile.csv": False, "checksum.bytes": True}, "not_matched"),
        ({}, "not_matched"),
        ({"profile.csv": "passed", "checksum.bytes": True}, "not_matched"),
    ],
)
def test_goal_requires_both_pinned_validation_facts(
    tmp_path: Path, facts: dict[str, object], expected: str
) -> None:
    from examples.reference_apps.workflow import write_requester_catalog

    catalog = WorkerCatalog(str(write_requester_catalog(tmp_path / "requester")))
    handler = next(
        item for item in catalog.decisions.values() if item.registration["role"] == "goal_check"
    )
    result = DecisionRunner().run(handler, job(handler), facts, guard=lambda: None)
    assert result.state == "valid"
    assert result.output == {"outcome": expected, "reasonCode": "reference_validations"}


def test_reference_goal_starts_both_capabilities_independently() -> None:
    from examples.reference_apps.workflow import goal_definitions
    from mycelial.planning import HierarchicalPlanner

    goal, method = goal_definitions({"name": "check", "version": "1", "sha256": "a" * 64})
    graph = HierarchicalPlanner([method], max_steps=8, max_depth=3).expand(
        method["definitionRef"], condition=lambda _: "matched"
    )
    assert graph.ready({}) == ["profile", "checksum"]
    assert goal["kind"] == "finite"
    assert [step["selectedContractRef"]["providerAgentId"] for step in graph.steps] == [
        "00000000-0000-4000-8000-000000000501",
        "00000000-0000-4000-8000-000000000502",
    ]


@pytest.mark.parametrize(
    ("facts", "expected"), [({"healthy": True}, "matched"), ({"healthy": False}, "not_matched")]
)
def test_standing_monitor_checks_registered_synthetic_health(
    tmp_path: Path, facts: dict[str, bool], expected: str
) -> None:
    from examples.reference_apps.workflow import write_requester_catalog

    catalog = WorkerCatalog(str(write_requester_catalog(tmp_path / "monitor")))
    handler = next(
        item
        for item in catalog.decisions.values()
        if item.registration["handlerRef"]["name"] == "reference-monitor_check"
    )
    result = DecisionRunner().run(handler, job(handler), facts, guard=lambda: None)
    assert result.state == "valid"
    assert result.output == {"outcome": expected, "reasonCode": "synthetic_health"}
