"""Recover actual committed plan bodies without allocating another planning attempt."""

from __future__ import annotations

import os
import platform
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import definition_reference
from tests.integration.record_removal_fixtures import erase_captured_records
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tests.test_decisions import installed
from tests.test_planning import step
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_PAYLOAD_PLANNING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual installed planner, TLS PostgreSQL, and independent custody",
    ),
]


def _setup(h: _Harness, *, goal_kind: str = "finite", **submission: Any) -> str:
    with h.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:goal:manage') "
                "WHERE principal_id=:id"
            ),
            {"id": h.principal},
        )
    handler = installed(
        h.source.directory, "goal_check", "{'outcome':'matched','reasonCode':'ok'}"
    ).registration
    goal: dict[str, Any] = {
        "definitionRef": {"name": "capture-goal", "version": "1", "sha256": "0" * 64},
        "kind": goal_kind,
        "inputSchema": {"type": "object"},
        "satisfactionCheckRefs": [handler["handlerRef"]],
    }
    goal["definitionRef"] = definition_reference(goal)
    method: dict[str, Any] = {
        "definitionRef": {"name": "capture-method", "version": "1", "sha256": "0" * 64},
        "goalTypeRef": goal["definitionRef"],
        "conditionRefs": [],
        "preference": 0,
        "steps": [step("only")],
    }
    method["definitionRef"] = definition_reference(method)
    for kind, body, key in [
        ("custom_handler", handler, "handlerRef"),
        ("goal_type", goal, "definitionRef"),
        ("planning_method", method, "definitionRef"),
    ]:
        result = h.call(
            {
                "operation": "register_configuration",
                "registration": {"commandId": str(uuid4()), "kind": kind, "body": body},
            }
        )
        assert "error" not in result, result
        result = h.call(
            {
                "operation": "activate_definition",
                "command": {
                    "commandId": str(uuid4()),
                    "expectedRevision": 0,
                    "kind": kind,
                    "definitionRef": body[key],
                    "command": "activate",
                },
            }
        )
        assert "error" not in result, result
    identifier = str(uuid4())
    actual = h.call(
        {
            "operation": "goal_submit",
            "body": {
                "commandId": str(uuid4()),
                "goalId": identifier,
                "goalTypeRef": goal["definitionRef"],
                **submission,
            },
        }
    )
    assert "error" not in actual, actual
    return identifier


def test_interrupted_activation_retries_same_api_and_plan_without_new_attempt() -> None:
    # Each prepaid future removal holds the existing custody terminal reserve.
    # This composite fixture needs more than the default 16-MiB test journal.
    with _harness("payload_plan_retry", custody_bytes=67108864) as h:
        goal = _setup(h)
        request = {"operation": "plan", "goalId": goal}
        assert h.call(
            request | {"interruptBeforeTerminal": True, "interruptKind": "plan_body"}
        ) == {"interruptedBeforeTerminal": True}
        with h.operator.begin() as connection:
            row = connection.execute(
                text(
                    "SELECT r.attempt_id,r.state,p.body FROM control.plan_runs r "
                    "JOIN payload.plan_bodies p USING(attempt_id)"
                )
            ).one()
            assert row.state == "active"
            graph = {
                "steps": row.body["plan"]["steps"],
                "parents": row.body["parents"],
                "methodRefs": row.body["plan"]["methodRefs"],
            }
            activation = {
                "operation": "activate_plan",
                "attemptId": str(row.attempt_id),
                "graph": graph,
            }
        recovered = h.call(activation)
        assert recovered.get("planId") == row.body["plan"]["planId"], recovered
        before = h.records()
        assert h.call(request) == recovered
        assert h.records() == before
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.plan_runs")).scalar_one() == 1
            )
        if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
            before = erase_captured_records(
                h.journal, h.volume, h.operator, principal=str(h.principal), expected={"plan_body"}
            )
        h.operator.dispose()
        h.source.destroy_database_volume()
        assert read_restore_prefix(h.journal)["records"] == before
