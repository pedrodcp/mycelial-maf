"""Interrupt goal and plan accounting at each boundary through the installed owner SDK."""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tests.integration.test_recovery_payload_planning_postgres import _setup
from tests.test_planning import step
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed goals and planner, TLS PostgreSQL, and independent custody",
    ),
]

_PENDING = {"error": "journal_capture_pending", "status": 503}
_CUSTODY = 67108864


def _facts(h: _Harness) -> dict[str, Any]:
    """Read every goal and plan row that these operations can change."""
    with h.operator.begin() as connection:
        return {
            name: connection.execute(
                text(
                    f"SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text),'[]') "  # noqa: S608
                    f"FROM control.{name} t"
                )
            ).scalar_one()
            for name in (
                "goals",
                "plan_runs",
                "plan_steps",
                "plan_checks",
                "goal_renewals",
                "goal_renewal_policies",
            )
        }


def _signed(h: _Harness, operation: str) -> list[dict[str, Any]]:
    """Return the signed records of one operation in their custody order."""
    return [
        item["record"]
        for item in h.records()
        if (item["record"]["data"].get("plan") or {}).get("operation") == operation
    ]


def _outage(h: _Harness, request: dict[str, Any]) -> None:
    """Refuse one change without a source effect while custody is down."""
    before = _facts(h)
    h.journal.stop_custodian()
    try:
        refused = h.call(request)
        assert refused == {"error": "journal_unavailable", "status": 503}, refused
        assert _facts(h) == before
    finally:
        h.journal.start_custodian()


def _interrupted_once(
    h: _Harness, request: dict[str, Any], operation: str, dependent: dict[str, Any]
) -> dict[str, Any]:
    """Stop the source before SQL, then before publication, then race two exact retries.

    Return the acknowledged result. The first signed proposal must be the one that
    the source commits, and only one terminal may exist for it.
    """
    before, earlier = _facts(h), len(_signed(h, operation))
    stopped = h.call(request | {"interruptAfterAccountingIntent": operation})
    assert stopped == {"interruptedAfterAccountingIntent": True}, stopped
    assert _facts(h) == before
    (intent,) = _signed(h, operation)[earlier:]
    assert intent["phase"] == "intent"

    fault = {"interruptBeforeTerminal": True, "interruptAccountingOperation": operation}
    stopped = h.call(request | fault)
    assert stopped == {"interruptedBeforeTerminal": True}, stopped
    changed = _facts(h)
    assert changed != before
    assert _signed(h, operation)[earlier:] == [intent]
    blocked = h.call(dependent)
    assert blocked == _PENDING, blocked

    h.journal.restart_custodian()
    with ThreadPoolExecutor(max_workers=2) as callers:
        retries = [callers.submit(h.call, request) for _ in range(2)]
        first, second = (retry.result(timeout=60) for retry in retries)
    assert "error" not in first, first
    assert second == first == h.call(request)
    assert _facts(h) == changed
    recorded = _signed(h, operation)[earlier:]
    assert [record["phase"] for record in recorded] == ["intent", "commit"]
    assert recorded[1]["transactionId"] == intent["transactionId"]
    assert recorded[1]["data"]["plan"] == intent["data"]["plan"]
    return first


def _lose_source(h: _Harness) -> None:
    """Read the same signed records after the source database is destroyed."""
    records = h.records()
    h.operator.dispose()
    h.source.destroy_database_volume()
    restored = read_restore_prefix(h.journal)
    assert restored["records"] == records
    assert restored["checkpoint"]["coverageScopes"] == []


def _activate_limits(h: _Harness, **changes: Any) -> None:
    limits = reference_limits() | changes
    _activate(h, "limits", limits, definition_reference(limits))


def _activate(h: _Harness, kind: str, body: dict[str, Any], reference: dict[str, str]) -> None:
    registration = {"commandId": str(uuid4()), "kind": kind, "body": body}
    command = {
        "commandId": str(uuid4()),
        "expectedRevision": 0,
        "kind": kind,
        "definitionRef": reference,
        "command": "activate",
    }
    for request in (
        {"operation": "register_configuration", "registration": registration},
        {"operation": "activate_definition", "command": command},
    ):
        result = h.call(request)
        assert "error" not in result, result


def _change(goal: str, revision: int, command: str, **values: Any) -> dict[str, Any]:
    body = {
        "commandId": str(uuid4()),
        "goalId": goal,
        "expectedRevision": revision,
        "command": command,
        **values,
    }
    return {"operation": "goal_change", "goalId": goal, "body": body}


def _step(h: _Harness, goal: str) -> dict[str, Any]:
    """Register one input and return the request that holds the only step."""
    artifact = str(uuid4())
    registered = h.call(
        {
            "operation": "register",
            "contentId": artifact,
            "privateValue": '{"decisionMetadata":{},"constraints":{},'
            '"inputDelivery":{"mode":"inline","input":{}}}',
            "classification": "internal",
            "contentClass": "input",
            "allowControl": True,
            "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
        }
    )
    assert registered.get("readable") is True, registered
    return {
        "operation": "prepare_step",
        "goalId": goal,
        "stepId": "only",
        "artifactId": artifact,
    }


def test_goal_commands_apply_once_after_each_interruption() -> None:
    with _harness("goal_command_faults", custody_bytes=_CUSTODY, capture_accounting=True) as h:
        _activate_limits(h, name="goal-command-faults", pursuedGoalLimit=2)
        existing = _setup(h, requestLimit=2)
        goal_type = h.call({"operation": "goal_read", "goalId": existing})["goalTypeRef"]

        def submit(identifier: str) -> dict[str, Any]:
            body = {
                "commandId": str(uuid4()),
                "goalId": identifier,
                "goalTypeRef": goal_type,
                "requestLimit": 2,
            }
            return {"operation": "goal_submit", "body": body}

        goal = str(uuid4())
        read = {"operation": "goal_read", "goalId": goal}
        submission, contender = submit(goal), submit(str(uuid4()))
        _outage(h, submission)
        submitted = _interrupted_once(h, submission, "goal_submit", read)
        assert submitted["lifecycle"] == "active" and submitted["revision"] == 1
        assert h.call(contender) == {"error": "rate_limited", "status": 429}

        increase = _change(goal, 1, "increase_request_limit", newRequestLimit=4)
        result = _interrupted_once(
            h, increase, "goal_change", {"operation": "begin_plan", "goalId": goal}
        )
        assert result["workBudget"]["requestLimit"] == 4
        assert result["workBudget"]["requestsUsed"] == 0

        # The cancelled goal frees its slot only after its own proof is published.
        cancelled = _interrupted_once(h, _change(goal, 2, "cancel"), "goal_change", read)
        assert cancelled["lifecycle"] == "cancelled" and cancelled["revision"] == 3
        assert h.call(contender)["lifecycle"] == "active"
        _lose_source(h)


@pytest.mark.parametrize("reason", ["cancelled", "expired"])
def test_goal_stop_commits_the_denial_while_custody_is_down(reason: str) -> None:
    with _harness("goal_stop_outage", custody_bytes=_CUSTODY, capture_accounting=True) as h:
        deadline = datetime.now(UTC) + timedelta(seconds=45)
        bound: dict[str, Any] = {"deadline": deadline.isoformat().replace("+00:00", "Z")}
        goal = _setup(h, requestLimit=2, **(bound if reason == "expired" else {}))
        planner = {"operation": "begin_plan", "goalId": goal}
        stop = _change(goal, 1, "cancel")
        if reason == "expired":
            stop = {"operation": "goal_read", "goalId": goal}
            time.sleep(max(0, (deadline - datetime.now(UTC)).total_seconds()) + 0.1)
        h.journal.stop_custodian()
        try:
            refused = h.call(stop)
            assert refused.get("status") == 503, refused
            denied = _facts(h)
            assert "error" in h.call(planner)
        finally:
            h.journal.start_custodian()
        (row,) = denied["goals"]
        assert row["record"]["lifecycle"] == reason and row["record"]["revision"] == 2
        assert "error" in h.call(planner)
        assert _facts(h) == denied and denied["plan_runs"] == []


def test_plan_attempts_and_step_slots_survive_each_interruption() -> None:
    with _harness("plan_faults", custody_bytes=_CUSTODY, capture_accounting=True) as h:
        _activate_limits(
            h, name="plan-faults", plannerSeconds=25, pursuedGoalLimit=2, runningTaskLimit=1
        )
        goal = _setup(h, requestLimit=2)
        read = {"operation": "goal_read", "goalId": goal}
        begin = {"operation": "begin_plan", "goalId": goal}
        _outage(h, begin)
        with ThreadPoolExecutor(max_workers=2) as callers:
            attempts = [callers.submit(h.call, begin) for _ in range(2)]
            results = [attempt.result(timeout=60) for attempt in attempts]
        (run,) = [result for result in results if "error" not in result]
        (denied,) = [result for result in results if "error" in result]
        assert denied["status"] in {409, 503}, denied
        assert run["revision"] == 1
        (retained,) = _facts(h)["plan_runs"]
        assert retained["attempt_id"] == run["attemptId"]

        abandon = {"operation": "abandon_plan", "attemptId": run["attemptId"]}
        assert h.call(abandon) == {"error": "planning_in_progress", "status": 409}
        elapsed = datetime.fromisoformat(retained["complete_by"]) - datetime.now(UTC)
        time.sleep(max(0, elapsed.total_seconds()) + 0.1)
        assert _interrupted_once(h, abandon, "plan_abandon", read) == {"abandoned": True}
        # The abandoned attempt keeps its spent revision.
        assert h.call(read)["workBudget"]["revisionsUsed"] == 1

        planned = h.call({"operation": "plan", "goalId": goal})
        assert "planId" in planned, planned
        assert h.call(read)["workBudget"]["revisionsUsed"] == 2
        prepare = _step(h, goal)
        ready = {"operation": "plan_ready", "goalId": goal}
        _outage(h, prepare)
        session = _interrupted_once(h, prepare, "plan_step_prepare", ready)
        release = {"operation": "abandon_step", **session}
        _outage(h, release)
        assert _interrupted_once(h, release, "plan_step_abandon", ready) == {"released": True}
        (held,) = _facts(h)["plan_steps"]
        assert held["released"] is True
        _lose_source(h)


def test_standing_renewal_tops_up_once_after_each_interruption() -> None:
    with _harness("renewal_faults", custody_bytes=_CUSTODY, capture_accounting=True) as h:
        goal = _setup(h, goal_kind="standing", requestLimit=2, revisionLimit=2)
        read = {"operation": "goal_read", "goalId": goal}
        policy: dict[str, Any] = {
            "name": "renewal-faults",
            "version": "1",
            "ownerId": h.settings.owner_id,
            "agentId": h.settings.instance_id,
            "goalRef": {"agentId": h.settings.instance_id, "goalId": goal},
            "enabled": True,
            "intervalSeconds": 60,
            "anchorAt": (datetime.now(UTC) - timedelta(hours=1, seconds=40))
            .isoformat()
            .replace("+00:00", "Z"),
            "targetRequestRemaining": 4,
            "targetRevisionRemaining": 3,
        }
        registration = {"commandId": str(uuid4()), "kind": "renewal_policy", "body": policy}
        registered = h.call({"operation": "register_configuration", "registration": registration})
        assert "error" not in registered, registered
        command = {
            "commandId": str(uuid4()),
            "expectedRevision": 0,
            "kind": "renewal_policy",
            "definitionRef": definition_reference(policy),
            "command": "activate",
        }
        activate = {"operation": "activate_definition", "command": command}
        _outage(h, activate)
        _interrupted_once(h, activate, "goal_renewal_policy", read)
        with h.operator.begin() as connection:
            floor = connection.execute(
                text("SELECT interval_floor FROM control.goal_renewal_policies WHERE goal_id=:id"),
                {"id": goal},
            ).scalar_one()
        earned = datetime.fromisoformat(policy["anchorAt"]) + timedelta(seconds=60 * (floor + 1))
        time.sleep(max(0, (earned - datetime.now(UTC)).total_seconds()) + 0.1)
        renew = {"operation": "renew_goal", "goalId": goal}
        _outage(h, renew)
        renewal = _interrupted_once(h, renew, "goal_renewal", read)["renewal"]
        assert renewal["requestsAfter"] == {"ceiling": 4, "used": 0}
        assert renewal["revisionsAfter"] == {"ceiling": 3, "used": 0}
        assert len(_facts(h)["goal_renewals"]) == 1
        _lose_source(h)


def test_derived_goal_changes_apply_once_after_each_interruption() -> None:
    """Cover the revision block and the outcome that no goal command makes."""
    with _harness("derived_goal_faults", custody_bytes=_CUSTODY, capture_accounting=True) as h:
        _activate_limits(h, name="derived-goal-faults", pursuedGoalLimit=2)
        goal = _setup(h, requestLimit=2, revisionLimit=1)
        read = {"operation": "goal_read", "goalId": goal}

        # The attempt spends the only revision, so the next begin blocks the goal.
        run = h.call({"operation": "begin_plan", "goalId": goal})
        assert "error" not in run, run
        time.sleep(2.1)
        abandoned = h.call({"operation": "abandon_plan", "attemptId": run["attemptId"]})
        assert abandoned == {"abandoned": True}, abandoned
        begin = {"operation": "begin_plan", "goalId": goal}
        _outage(h, begin)
        before = _facts(h)
        stopped = h.call(begin | {"interruptAfterAccountingIntent": "plan_block"})
        assert stopped == {"interruptedAfterAccountingIntent": True}, stopped
        assert _facts(h) == before
        fault = {"interruptBeforeTerminal": True, "interruptAccountingOperation": "plan_block"}
        assert h.call(begin | fault) == {"interruptedBeforeTerminal": True}
        assert h.call(read) == _PENDING
        assert _facts(h)["plan_runs"] == before["plan_runs"]
        # The service's own relay publisher completes this block; no owner call does.
        assert h.call(begin) == _PENDING
        assert h.call({"operation": "publish_accounting_changes"}) == {"completed": True}
        assert h.call(read)["blockers"] == ["revision_allowance_exhausted"]
        signed = _signed(h, "plan_block")
        assert [record["phase"] for record in signed] == ["intent", "commit"]
        assert signed[0]["transactionId"] == signed[1]["transactionId"]

        # The default evidence is absent, so the evaluation records only this blocker.
        evaluated = str(uuid4())
        goal_type = _facts(h)["goals"][0]["record"]["goalTypeRef"]
        submitted = h.call(
            {
                "operation": "goal_submit",
                "body": {
                    "commandId": str(uuid4()),
                    "goalId": evaluated,
                    "goalTypeRef": goal_type,
                },
            }
        )
        assert "error" not in submitted, submitted
        evaluate = {"operation": "goal_evaluate", "goalId": evaluated}
        _outage(h, evaluate)
        outcome = _interrupted_once(
            h, evaluate, "goal_outcome", {"operation": "goal_read", "goalId": evaluated}
        )
        assert outcome["blockers"] == ["goal_evidence_missing"] and outcome["revision"] == 2
        _lose_source(h)


def test_subgoal_checks_are_spent_once_after_each_interruption() -> None:
    with _harness(
        "subgoal_faults", custody_bytes=_CUSTODY, capture_accounting=True, capture_session=True
    ) as h:
        _activate_limits(h, name="subgoal-faults", plannerSeconds=20)
        goal = _setup(h)
        read = {"operation": "goal_read", "goalId": goal}
        goal_type = h.call(read)["goalTypeRef"]
        (catalog,) = [
            path for path in h.source.directory.glob("*.json") if '"goal_check"' in path.read_text()
        ]
        (installed,) = json.loads(catalog.read_text())["handlers"]
        names = ("begun", "finished", "lost")

        def method(name: str, preference: int, steps: list[dict[str, Any]]) -> dict[str, str]:
            body: dict[str, Any] = {
                "definitionRef": {"name": name, "version": "1", "sha256": "0" * 64},
                "goalTypeRef": goal_type,
                "conditionRefs": [],
                "preference": preference,
                "steps": steps,
            }
            body["definitionRef"] = definition_reference(body)
            _activate(h, "planning_method", body, body["definitionRef"])
            return dict(body["definitionRef"])

        leaf = method("subgoal-leaf", 10, [step("child")])
        subgoals = [
            {
                "stepId": name,
                "kind": "subgoal",
                "goalTypeRef": goal_type,
                "methodRef": leaf,
                "dependencies": [],
                "inputBindings": [
                    {"targetPointer": "", "source": {"kind": "goal_input", "pointer": ""}}
                ],
            }
            for name in names
        ]
        root = method("a-subgoal-root", 0, subgoals)
        planned = h.call({"operation": "plan", "goalId": goal})
        assert root in planned.get("methodRefs", []), planned

        with source_profile(
            h.journal,
            h.settings,
            additional_files={"planning-condition.py": Path(installed["script"]).read_text()},
        ) as volume:
            checking = replace(h, volume=volume)

            def check(name: str) -> dict[str, Any]:
                return {
                    "operation": "check_subgoal",
                    "goalId": goal,
                    "stepId": name,
                    "evidence": [f"{name}/child" for name in names],
                    "handler": installed["registration"],
                }

            def signed(operation: str, since: int) -> list[str]:
                return [record["phase"] for record in _signed(h, operation)[since:]]

            # A source that ends after the spent check is recorded never repeats it.
            _outage(checking, check("begun"))
            begun = _interrupted_once(checking, check("begun"), "plan_check_begin", read)
            assert begun == {"state": "checking"}

            fault = {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "plan_check_complete",
            }
            stopped = checking.call(check("finished") | fault)
            assert stopped == {"interruptedBeforeTerminal": True}, stopped
            assert signed("plan_check_complete", 0) == ["intent"]
            assert checking.call(read) == _PENDING
            assert checking.call(check("finished")) == {"state": "matched"}
            assert checking.call(check("finished")) == {"state": "matched"}
            assert signed("plan_check_complete", 0) == ["intent", "commit"]

            # The outcome is lost before SQL. The retry reports the spent check only.
            stopped = checking.call(
                check("lost") | {"interruptAfterAccountingIntent": "plan_check_complete"}
            )
            assert stopped == {"interruptedAfterAccountingIntent": True}, stopped
            retained = _facts(h)
            assert {row["step_id"]: row["state"] for row in retained["plan_checks"]} == {
                "begun": "checking",
                "finished": "matched",
                "lost": "checking",
            }
            assert checking.call(check("lost")) == {"state": "checking"}
            assert _facts(h) == retained
            assert signed("plan_check_complete", 2) == ["intent"]
        _lose_source(h)


# A goal keeps its relays while it is not finished, so the shared relay limit is the
# largest number of rows that one capacity check can read.
_RELAY_LIMIT = 4096
_COPY_GOALS = """
    WITH source AS (
        SELECT g.*,to_jsonb(g) AS body FROM control.goals g WHERE goal_id=:goal
    ), copies AS (
        SELECT gen_random_uuid() AS id FROM generate_series(1,:count)
    ), added AS (
        INSERT INTO control.goals
        SELECT (jsonb_populate_record(NULL::control.goals, body || jsonb_build_object(
            'goal_id',id,
            'record',jsonb_set(source.record,'{goalRef,goalId}',to_jsonb(id::text))))).*
        FROM source,copies
    )
    INSERT INTO control.recovery_accounting_changes
        (change_id,family,subject,profile_sha256,mutation_xid,capsule,intent_receipt,
         terminal_receipt)
    SELECT gen_random_uuid(),c.family,copies.id,c.profile_sha256,c.mutation_xid,c.capsule,
        c.intent_receipt,c.terminal_receipt
    FROM copies,(SELECT * FROM control.recovery_accounting_changes
        WHERE family='goals' AND subject=:goal ORDER BY ordinal DESC LIMIT 1) c
"""
_COPY_STEPS = """
    WITH copies AS (
        SELECT gen_random_uuid() AS id FROM generate_series(1,:count)
    ), added AS (
        INSERT INTO control.plan_steps
        SELECT (jsonb_populate_record(NULL::control.plan_steps, to_jsonb(s)
            || jsonb_build_object('step_id',copies.id::text,'operation_id',copies.id))).*
        FROM control.plan_steps s,copies
    )
    INSERT INTO control.recovery_accounting_changes
        (change_id,family,subject,profile_sha256,mutation_xid,capsule,intent_receipt,
         terminal_receipt)
    SELECT gen_random_uuid(),c.family,c.subject,c.profile_sha256,c.mutation_xid,
        jsonb_set(c.capsule,'{after,step,operationId}',to_jsonb(copies.id::text)),
        c.intent_receipt,c.terminal_receipt
    FROM copies,(SELECT * FROM control.recovery_accounting_changes
        WHERE capsule->'plan'->>'operation' IN ('plan_step_prepare','plan_step_abandon')) c
"""


@pytest.mark.parametrize("selection", ["goals", "steps"])
def test_full_capacity_recheck_stays_below_the_safety_lock_wait(
    selection: str, record_property: Callable[[str, object], None]
) -> None:
    """Time the locked recheck of the largest relay set with rows of a real size."""
    with _harness("capacity_lock", custody_bytes=_CUSTODY, capture_accounting=True) as h:
        _activate_limits(h, name="capacity-lock", plannerSeconds=20)
        goal = _setup(h, requestLimit=2)
        if selection == "steps":
            planned = h.call({"operation": "plan", "goalId": goal})
            assert "planId" in planned, planned
            session = h.call(_step(h, goal))
            assert session.get("stepId") == "only", session
            assert h.call({"operation": "abandon_step", **session}) == {"released": True}
        else:
            assert h.call(_change(goal, 1, "cancel"))["lifecycle"] == "cancelled"
        with h.operator.begin() as connection:
            relays = "control.recovery_accounting_changes"
            present = connection.execute(text(f"SELECT count(*) FROM {relays}")).scalar_one()  # noqa: S608
            connection.execute(
                text(f"ALTER TABLE {relays} DISABLE TRIGGER immutable_accounting_relay")
            )
            if selection == "steps":
                connection.execute(text(_COPY_STEPS), {"count": (_RELAY_LIMIT - present) // 2})
            else:
                connection.execute(
                    text(_COPY_GOALS), {"goal": goal, "count": _RELAY_LIMIT - present}
                )
            connection.execute(
                text(f"ALTER TABLE {relays} ENABLE TRIGGER immutable_accounting_relay")
            )
            connection.execute(text("ANALYZE"))
        measured = h.call(
            {"operation": "measure_capacity_lock", "selection": selection, "repeats": 5}
        )
        assert "error" not in measured, measured
        record_property(selection, measured)
        assert measured["rows"] >= _RELAY_LIMIT - 64, measured
        # The source connections wait at most one second for a lock.
        assert max(measured["held"]) < 1 and max(measured["waited"]) < 1, measured
        print(selection, measured)
