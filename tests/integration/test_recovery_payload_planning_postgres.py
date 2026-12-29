"""Recover actual committed plan bodies without allocating another planning attempt."""

from __future__ import annotations

import os
import platform
from datetime import datetime
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.trusted_process import InstalledProcess
from tests.integration.record_removal_fixtures import erase_captured_records
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tests.test_decisions import installed
from tests.test_planning import step
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_PAYLOAD_PLANNING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual installed planner, TLS PostgreSQL, and independent custody",
    ),
]


def _setup(
    h: _Harness,
    *,
    goal_kind: str = "finite",
    condition_refs: list[dict[str, str]] | None = None,
    **submission: Any,
) -> str:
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
        "conditionRefs": condition_refs or [],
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


def test_live_planning_holder_retries_original_condition_before_dispatch() -> None:
    with _harness(
        "condition_retry",
        custody_bytes=67108864,
        capture_accounting=True,
        capture_session=True,
    ) as h:
        template = installed(
            h.source.directory, "planning_condition", "{'outcome':'matched','reasonCode':'ok'}"
        )
        assert isinstance(template.process, InstalledProcess)
        handlers = []
        for suffix in ("first", "second"):
            body = template.registration | {
                "handlerRef": {
                    "name": f"condition-retry-{suffix}",
                    "version": "1",
                    "sha256": "0" * 64,
                }
            }
            body["handlerRef"] = definition_reference(body)
            handlers.append(body)
        limits = reference_limits()
        limits.update(name="condition-retry", version="1", plannerSeconds=20)
        definitions = [
            ("limits", limits, definition_reference(limits)),
            *[("custom_handler", body, body["handlerRef"]) for body in handlers],
        ]
        for kind, body, reference in definitions:
            assert "error" not in h.call(
                {
                    "operation": "register_configuration",
                    "registration": {"commandId": str(uuid4()), "kind": kind, "body": body},
                }
            )
            assert "error" not in h.call(
                {
                    "operation": "activate_definition",
                    "command": {
                        "commandId": str(uuid4()),
                        "expectedRevision": 0,
                        "kind": kind,
                        "definitionRef": reference,
                        "command": "activate",
                    },
                }
            )
        goal = _setup(h, condition_refs=[body["handlerRef"] for body in handlers])
        with source_profile(
            h.journal,
            h.settings,
            additional_files={"planning-condition.py": template.process.path.read_text()},
        ) as volume:
            result = collection_call(
                h.journal,
                volume,
                {
                    "operation": "retry_planning_condition",
                    "principalId": str(h.principal),
                    "captureAccounting": True,
                    "goalId": goal,
                    "handlers": handlers,
                },
            )
        assert result.get("firstTick") is True and result.get("retried") is True, result
        assert result["replacementTick"] is False
        # Begin proof is still pending when the replacement calls plan.
        assert result["replacement"] == "journal_capture_pending"
        assert result["selected"] == 1
        assert result["interruptedTerminals"] == ["plan_begin", "plan_activate"]
        proposal, rolled_back = result["beginProposal"], result["rolledBackBegin"]
        assert rolled_back.get("attempt_id") is None and rolled_back["jobs"] == []
        assert rolled_back["evaluation"]["state"] == "evaluating"
        pending_begin, pending_activation = result["pendingBegin"], result["pendingActivation"]
        assert pending_begin["state"] == "planning" and pending_begin["jobs"] == []
        assert pending_begin["attempt_id"] == proposal["attemptId"]
        assert pending_begin["plan_id"] == proposal["planId"]
        assert pending_begin["holder"] == proposal["holderId"]
        assert datetime.fromisoformat(pending_begin["complete_by"]) == datetime.fromisoformat(
            proposal["completeBy"]
        )
        before, after = result["before"], result["after"]
        rolled_back_activation = result["rolledBackActivation"]
        assert before["state"] == "planning" and after["state"] == "active"
        assert rolled_back_activation["state"] == "planning"
        assert pending_activation["state"] == "active"
        for field in ("attempt_id", "holder", "complete_by", "plan_id"):
            assert (
                pending_begin[field] == before[field] == pending_activation[field] == after[field]
            )
        for snapshot in (pending_begin, before, rolled_back_activation):
            assert snapshot["evaluation"] == rolled_back["evaluation"]
        assert before["evaluation"]["state"] == "evaluating"
        assert after["evaluation"] == before["evaluation"] | {"state": "done", "outcome": "revised"}
        assert pending_activation["evaluation"] == after["evaluation"]
        assert result["planId"] == before["plan_id"]
        first, second, retried = result["jobsPrepared"]
        assert first != second and retried == second
        assert before["jobs"] == [{"job_id": first, "occupied": False, "outcome": "valid"}]
        assert after["jobs"] == [
            *before["jobs"],
            {"job_id": second, "occupied": False, "outcome": "valid"},
        ]
        assert rolled_back_activation["jobs"] == after["jobs"]
        assert pending_activation["jobs"] == after["jobs"]
        owner = result["interruptedOwner"]
        records = [entry["record"] for entry in h.records()]
        for operation in ("plan_begin", "plan_activate"):
            assert [
                record["phase"]
                for record in records
                if record["data"].get("plan", {}).get("operation") == operation
            ] == ["intent", "commit"]
        assert [
            record["phase"]
            for record in records
            if record["data"].get("plan", {}).get("ownerOperationId") == owner
        ] == ["intent", "commit"]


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
