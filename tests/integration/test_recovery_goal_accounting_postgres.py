"""Check signed goal budget evidence through the installed owner SDK."""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tests.integration.test_recovery_payload_planning_postgres import _setup
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed goals and planner, TLS PostgreSQL, and independent custody",
    ),
]


def _increase(goal: str, *, revision: int = 1, limit: int = 4) -> dict[str, Any]:
    return {
        "operation": "goal_change",
        "goalId": goal,
        "body": {
            "commandId": str(uuid4()),
            "goalId": goal,
            "expectedRevision": revision,
            "command": "increase_request_limit",
            "newRequestLimit": limit,
        },
    }


def _counters(harness: _Harness, goal: str) -> tuple[int, int, int]:
    with harness.operator.begin() as connection:
        revision, budget = connection.execute(
            text(
                "SELECT record->'revision',record->'workBudget' FROM control.goals "
                "WHERE goal_id=:id"
            ),
            {"id": goal},
        ).one()
        runs = connection.execute(
            text("SELECT count(*) FROM control.plan_runs WHERE goal_id=:id"), {"id": goal}
        ).scalar_one()
        return int(revision), int(budget["requestLimit"]), int(runs)


@contextmanager
def _damage_local_release(
    h: _Harness, goal: str, operation: str, *, hidden: bool = False
) -> Iterator[None]:
    """Make the exact local proof invalid or unavailable in the disposable database."""
    with h.operator.begin() as connection:
        change, original = connection.execute(
            text("""
                SELECT change_id,terminal_receipt->>'signature'
                FROM control.recovery_accounting_changes WHERE family='goals' AND subject=:goal
                AND capsule->'plan'->>'operation'=:operation
                ORDER BY ordinal DESC LIMIT 1
            """),
            {"goal": goal, "operation": operation},
        ).one()
    assert isinstance(original, str) and original

    def replace(previous: UUID, identifier: UUID, signature: str) -> None:
        with h.operator.begin() as connection:
            connection.execute(
                text(
                    "ALTER TABLE control.recovery_accounting_changes "
                    "DISABLE TRIGGER immutable_accounting_relay"
                )
            )
            result = connection.execute(
                text("""
                    UPDATE control.recovery_accounting_changes SET change_id=:identifier,
                        terminal_receipt=jsonb_set(terminal_receipt,'{signature}',
                            to_jsonb(CAST(:signature AS text)),false)
                    WHERE change_id=:previous
                """),
                {"previous": previous, "identifier": identifier, "signature": signature},
            )
            assert result.rowcount == 1
            connection.execute(
                text(
                    "ALTER TABLE control.recovery_accounting_changes "
                    "ENABLE TRIGGER immutable_accounting_relay"
                )
            )

    replacement = uuid4() if hidden else change
    signature = original if hidden else ("A" if original[0] != "A" else "B") + original[1:]
    replace(change, replacement, signature)
    try:
        yield
    finally:
        replace(replacement, change, original)


def test_pending_goal_budget_blocks_planner_until_exact_publication() -> None:
    with _harness("goal_budget_publication", custody_bytes=67108864, capture_accounting=True) as h:
        goal = _setup(h, requestLimit=2)
        request = _increase(goal)
        planner = {"operation": "begin_plan", "goalId": goal}
        assert h.call(
            request
            | {"interruptBeforeTerminal": True, "interruptAccountingOperation": "goal_change"}
        ) == {"interruptedBeforeTerminal": True}
        assert _counters(h, goal) == (2, 4, 0)
        assert h.call({"operation": "goal_read", "goalId": goal}) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
        assert h.call(planner) == {"error": "journal_capture_pending", "status": 503}
        assert h.call(_increase(goal, revision=2, limit=6)) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
        assert _counters(h, goal) == (2, 4, 0)
        result = h.call(request)
        assert result["workBudget"]["requestLimit"] == 4
        assert result["workBudget"]["requestsUsed"] == 0
        assert h.call(request) == result
        attempt = h.call(planner)
        assert attempt["revision"] == 1
        assert _counters(h, goal) == (3, 4, 1)
        records = h.records()
        accounting = [record for record in records if "accounting" in record["record"]["scopes"]]
        serialized = json.dumps(accounting)
        assert "goal_change" in serialized and "plan_begin" in serialized
        assert "capture-method" not in serialized and "capture-goal" not in serialized
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert restored["records"] == records
        assert restored["checkpoint"]["coverageScopes"] == []


def test_custody_outage_preserves_budget_and_same_eligible_request_applies_once() -> None:
    with _harness("goal_budget_unavailable", custody_bytes=67108864, capture_accounting=True) as h:
        goal = _setup(h, requestLimit=2)
        request = _increase(goal)
        h.journal.stop_custodian()
        try:
            failure = h.call(request)
            assert failure.get("error") == "journal_unavailable", failure
            assert _counters(h, goal) == (1, 2, 0)
        finally:
            h.journal.start_custodian()
        result = h.call(request)
        assert result["workBudget"]["requestLimit"] == 4
        assert h.call(request) == result
        assert _counters(h, goal) == (2, 4, 0)


def test_plan_step_hold_and_release_wait_for_their_exact_terminals() -> None:
    with _harness("plan_step_publication", custody_bytes=67108864, capture_accounting=True) as h:
        limits = reference_limits()
        limits.update(
            name="recovery-plan-window",
            plannerSeconds=20,
            acceptanceSeconds=60,
            pursuedGoalLimit=2,
            runningTaskLimit=1,
        )
        reference = definition_reference(limits)
        assert "error" not in h.call(
            {
                "operation": "register_configuration",
                "registration": {"commandId": str(uuid4()), "kind": "limits", "body": limits},
            }
        )
        assert "error" not in h.call(
            {
                "operation": "activate_definition",
                "command": {
                    "commandId": str(uuid4()),
                    "expectedRevision": 0,
                    "kind": "limits",
                    "definitionRef": reference,
                    "command": "activate",
                },
            }
        )
        goal = _setup(h, requestLimit=2)
        goal_type = h.call({"operation": "goal_read", "goalId": goal})["goalTypeRef"]
        competing_goal = str(uuid4())
        assert (
            h.call(
                {
                    "operation": "goal_submit",
                    "body": {
                        "commandId": str(uuid4()),
                        "goalId": competing_goal,
                        "goalTypeRef": goal_type,
                    },
                }
            )["lifecycle"]
            == "active"
        )
        plan_request = {"operation": "plan", "goalId": goal}
        interrupted_activation = plan_request | {
            "interruptBeforeTerminal": True,
            "interruptActivationQuota": True,
            "interruptAccountingOperation": "storage_adjustment",
        }
        assert h.call(interrupted_activation) == {"interruptedBeforeTerminal": True}
        active = _counters(h, goal)
        assert h.call(interrupted_activation) == {"interruptedBeforeTerminal": True}
        assert _counters(h, goal) == active
        result = h.call(plan_request)
        assert "planId" in result, result
        other_plan = h.call({"operation": "plan", "goalId": competing_goal})
        assert "planId" in other_plan, other_plan
        artifact = str(uuid4())
        original = h.call(
            {
                "operation": "register",
                "contentId": artifact,
                "privateValue": json.dumps(
                    {
                        "decisionMetadata": {},
                        "inputDelivery": {"mode": "inline", "input": {}},
                        "constraints": {},
                    }
                ),
                "classification": "internal",
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
            }
        )
        assert original.get("readable") is True, original
        prepare = {
            "operation": "prepare_step",
            "goalId": goal,
            "stepId": "only",
            "artifactId": artifact,
        }
        observe = {"operation": "plan_ready", "goalId": goal}
        assert h.call(prepare | {"interruptAfterAccountingIntent": "plan_step_prepare"}) == {
            "interruptedAfterAccountingIntent": True,
        }
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.plan_steps")).scalar_one()
                == 0
            )
        first_proposals = [
            item["record"]["data"]["plan"]["proposal"]["step"]
            for item in h.records()
            if item["record"]["phase"] == "intent"
            and item["record"]["data"].get("plan", {}).get("operation") == "plan_step_prepare"
        ]
        assert len(first_proposals) == 1
        first = first_proposals[0]
        assert h.call(
            prepare
            | {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "plan_step_prepare",
            }
        ) == {"interruptedBeforeTerminal": True}
        with h.operator.begin() as connection:
            held = connection.execute(
                text("""
                SELECT operation_id,started_at,accept_by,input_due_by,complete_by,released
                FROM control.plan_steps
            """)
            ).one()
        assert str(held.operation_id) == first["operationId"]
        assert held.started_at == datetime.fromisoformat(first["startedAt"])
        assert held.accept_by == datetime.fromisoformat(first["acceptBy"])
        assert held.input_due_by == datetime.fromisoformat(first["inputDueBy"])
        assert held.complete_by == datetime.fromisoformat(first["completeBy"])
        assert not held.released
        assert h.call(observe) == {"error": "journal_capture_pending", "status": 503}
        conflict = h.call(prepare | {"artifactId": str(uuid4())})
        assert conflict == {"error": "conflict", "status": 409}
        session = h.call(prepare)
        assert session.get("stepId") == "only", session
        assert h.call(prepare) == session
        release = {"operation": "abandon_step", **session}
        assert h.call(
            release
            | {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "plan_step_abandon",
            }
        ) == {"interruptedBeforeTerminal": True}
        assert h.call(observe) == {"error": "journal_capture_pending", "status": 503}
        contender = prepare | {"goalId": competing_goal}
        assert h.call(contender) == {"error": "journal_capture_pending", "status": 503}
        assert h.call(release) == {"released": True}
        assert h.call(prepare) == {"error": "plan_step_closed", "status": 409}
        assert h.call(observe) == {"steps": []}
        with _damage_local_release(h, goal, "plan_step_abandon"):
            assert h.call(contender) == {"error": "journal_identity_mismatch", "status": 403}
            with h.operator.begin() as connection:
                assert (
                    connection.execute(text("SELECT count(*) FROM control.plan_steps")).scalar_one()
                    == 1
                )
        shorter = {**limits, "name": "release-observation-window", "acceptanceSeconds": 5}
        assert "error" not in h.call(
            {
                "operation": "register_configuration",
                "registration": {"commandId": str(uuid4()), "kind": "limits", "body": shorter},
            }
        )
        assert "error" not in h.call(
            {
                "operation": "activate_definition",
                "command": {
                    "commandId": str(uuid4()),
                    "expectedRevision": 1,
                    "kind": "limits",
                    "definitionRef": definition_reference(shorter),
                    "command": "activate",
                },
            }
        )
        goal_revision = h.call({"operation": "goal_read", "goalId": goal})["revision"]
        unrelated = _increase(goal, revision=goal_revision)
        assert h.call(
            unrelated
            | {"interruptBeforeTerminal": True, "interruptAccountingOperation": "goal_change"}
        ) == {"interruptedBeforeTerminal": True}
        contender_session = h.call(contender)
        assert contender_session.get("stepId") == "only", contender_session
        assert h.call(unrelated)["workBudget"]["requestLimit"] == 4

        # Let the second prepared step reach its real acceptance deadline without sending it.
        with h.operator.begin() as connection:
            deadline = connection.execute(
                text("SELECT accept_by FROM control.plan_steps WHERE attempt_id=:id"),
                {"id": contender_session["attemptId"]},
            ).scalar_one()
        wait = max(0, (deadline - datetime.now(UTC)).total_seconds())
        assert wait <= 5
        time.sleep(wait + 0.05)
        observed = {"operation": "plan_ready", "goalId": competing_goal}
        observation_fault = {
            "interruptBeforeTerminal": True,
            "interruptAccountingOperation": "plan_step_release",
        }
        assert h.call(observed | observation_fault) == {"interruptedBeforeTerminal": True}
        abandon_observed = {"operation": "abandon_step", **contender_session}
        assert h.call(abandon_observed | observation_fault) == {"interruptedBeforeTerminal": True}
        assert h.call(abandon_observed) == {"released": True}
        assert h.call(observed) == {"steps": []}
        with _damage_local_release(h, competing_goal, "plan_step_release", hidden=True):
            assert h.call(abandon_observed) == {"error": "journal_capture_pending", "status": 503}
        assert h.call(abandon_observed) == {"released": True}

        goal_revision = h.call({"operation": "goal_read", "goalId": goal})["revision"]
        suspend = {
            "operation": "goal_change",
            "goalId": goal,
            "body": {
                "commandId": str(uuid4()),
                "goalId": goal,
                "expectedRevision": goal_revision,
                "command": "suspend",
            },
        }
        newcomer = {
            "operation": "goal_submit",
            "body": {"commandId": str(uuid4()), "goalId": str(uuid4()), "goalTypeRef": goal_type},
        }
        assert h.call(
            suspend
            | {"interruptBeforeTerminal": True, "interruptAccountingOperation": "goal_change"}
        ) == {"interruptedBeforeTerminal": True}
        assert h.call(newcomer) == {"error": "rate_limited", "status": 429}
        assert h.call(suspend)["lifecycle"] == "suspended"
        with _damage_local_release(h, goal, "goal_change"):
            assert h.call(newcomer) == {"error": "journal_identity_mismatch", "status": 403}
            with h.operator.begin() as connection:
                assert (
                    connection.execute(text("SELECT count(*) FROM control.goals")).scalar_one() == 2
                )
        assert h.call(newcomer)["lifecycle"] == "active"


def test_reclaim_leaves_each_goal_guard_working() -> None:
    """Only a goal's latest relay stays, and slots, retries and admission still answer."""
    with _harness("goal_relay_reclaim", custody_bytes=67108864, capture_accounting=True) as h:

        def reclaimed() -> dict[str, list[str]]:
            assert h.call({"operation": "reclaim_accounting"}) == {"reclaimed": True}
            with h.operator.begin() as connection:
                rows = connection.execute(
                    text("""
                        SELECT subject::text,capsule#>>'{plan,operation}'
                        FROM control.recovery_accounting_changes WHERE family='goals'
                        ORDER BY ordinal
                    """)
                ).all()
            kept: dict[str, list[str]] = {}
            for subject, operation in rows:
                kept.setdefault(subject, []).append(operation)
            return kept

        limits = reference_limits()
        limits.update(
            name="recovery-goal-reclaim",
            plannerSeconds=20,
            pursuedGoalLimit=2,
            runningTaskLimit=1,
        )
        registration = {"commandId": str(uuid4()), "kind": "limits", "body": limits}
        activation = {
            "commandId": str(uuid4()),
            "expectedRevision": 0,
            "kind": "limits",
            "definitionRef": definition_reference(limits),
            "command": "activate",
        }
        for request in (
            {"operation": "register_configuration", "registration": registration},
            {"operation": "activate_definition", "command": activation},
        ):
            assert "error" not in h.call(request)
        goal, other, newcomer = _setup(h, requestLimit=2), str(uuid4()), str(uuid4())
        goal_type = h.call({"operation": "goal_read", "goalId": goal})["goalTypeRef"]

        def submit(identifier: str) -> dict[str, Any]:
            body = {
                "commandId": str(uuid4()),
                "goalId": identifier,
                "goalTypeRef": goal_type,
            }
            return h.call({"operation": "goal_submit", "body": body})

        assert submit(other)["lifecycle"] == "active"
        artifact = str(uuid4())
        value = {
            "decisionMetadata": {},
            "inputDelivery": {"mode": "inline", "input": {}},
            "constraints": {},
        }
        registered = h.call(
            {
                "operation": "register",
                "contentId": artifact,
                "privateValue": json.dumps(value),
                "classification": "internal",
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
            }
        )
        assert registered.get("readable") is True, registered
        for identifier in (goal, other):
            request = {"operation": "plan", "goalId": identifier}
            planned = h.call(request)
            assert "planId" in planned, planned
        prepare = {"operation": "prepare_step", "stepId": "only", "artifactId": artifact}
        session = h.call(prepare | {"goalId": goal})
        assert session.get("stepId") == "only", session
        kept = reclaimed()
        assert kept[goal] == ["plan_step_prepare"] and len(kept[other]) == 1
        # The held step still counts, and its exact retry still finds it.
        assert h.call(prepare | {"goalId": goal}) == session
        assert "error" in h.call(prepare | {"goalId": other})

        release = {"operation": "abandon_step", **session}
        assert h.call(release) == {"released": True}
        assert reclaimed()[goal] == ["plan_step_abandon"]
        assert h.call(release) == {"released": True}
        held = h.call(prepare | {"goalId": other})
        assert held.get("stepId") == "only", held

        assert submit(newcomer) == {"error": "rate_limited", "status": 429}
        revision = h.call({"operation": "goal_read", "goalId": goal})["revision"]
        suspend = {
            "commandId": str(uuid4()),
            "goalId": goal,
            "expectedRevision": revision,
            "command": "suspend",
        }
        changed = {"operation": "goal_change", "goalId": goal, "body": suspend}
        assert h.call(changed)["lifecycle"] == "suspended"
        assert reclaimed()[goal] == ["goal_change"]
        assert h.call(changed)["lifecycle"] == "suspended"
        assert submit(newcomer)["lifecycle"] == "active"

        # A finished goal keeps only a marker, but not while it still holds a step.
        def cancel(identifier: str) -> dict[str, Any]:
            current = h.call({"operation": "goal_read", "goalId": identifier})["revision"]
            body = {
                "commandId": str(uuid4()),
                "goalId": identifier,
                "expectedRevision": current,
                "command": "cancel",
            }
            command = {"operation": "goal_change", "goalId": identifier, "body": body}
            assert h.call(command)["lifecycle"] == "cancelled"
            return command

        def markers() -> dict[str, str]:
            with h.operator.begin() as connection:
                rows = connection.execute(
                    text("""
                        SELECT subject::text,facts->>'lifecycle'
                        FROM control.recovery_relay_tombstones
                        WHERE relay_kind='accounting_change'
                    """)
                )
                return {row[0]: row[1] for row in rows}

        assert markers() == {}
        ended = [cancel(goal), cancel(other)]
        reclaimed()
        kept = reclaimed()
        assert goal not in kept and len(kept[other]) == 1
        assert markers() == {goal: "cancelled"}
        assert h.call({"operation": "abandon_step", **held}) == {"released": True}
        reclaimed()
        assert other not in reclaimed()
        assert markers() == {goal: "cancelled", other: "cancelled"}
        for command in ended:
            assert h.call(command)["lifecycle"] == "cancelled"
        assert h.call({"operation": "abandon_step", **held}) == {"released": True}
        assert submit(str(uuid4()))["lifecycle"] == "active"
        assert submit(str(uuid4())) == {"error": "rate_limited", "status": 429}
        with (
            pytest.raises(DBAPIError, match="captured_goal_retained"),
            h.operator.begin() as connection,
        ):
            connection.execute(
                text("""
                    UPDATE control.goals SET record=jsonb_set(record,'{lifecycle}','"active"')
                    WHERE goal_id=:goal
                """),
                {"goal": goal},
            )


def test_standing_renewal_reuses_the_original_interval_after_publication() -> None:
    with _harness(
        "standing_renewal_accounting", custody_bytes=67108864, capture_accounting=True
    ) as h:
        goal = _setup(h, goal_kind="standing", requestLimit=2, revisionLimit=2)
        anchor = datetime.now(UTC) - timedelta(hours=1, seconds=12)
        period = 20
        policy = {
            "name": "private-renewal-policy",
            "version": "1",
            "ownerId": h.settings.owner_id,
            "agentId": h.settings.instance_id,
            "goalRef": {"agentId": h.settings.instance_id, "goalId": goal},
            "enabled": True,
            "intervalSeconds": period,
            "anchorAt": anchor.isoformat().replace("+00:00", "Z"),
            "targetRequestRemaining": 4,
            "targetRevisionRemaining": 3,
        }
        registration = h.call(
            {
                "operation": "register_configuration",
                "registration": {
                    "commandId": str(uuid4()),
                    "kind": "renewal_policy",
                    "body": policy,
                },
            }
        )
        assert "error" not in registration, registration
        activated = h.call(
            {
                "operation": "activate_definition",
                "command": {
                    "commandId": str(uuid4()),
                    "expectedRevision": 0,
                    "kind": "renewal_policy",
                    "definitionRef": definition_reference(policy),
                    "command": "activate",
                },
            }
        )
        assert "error" not in activated, activated
        with h.operator.begin() as connection:
            floor = connection.execute(
                text("SELECT interval_floor FROM control.goal_renewal_policies WHERE goal_id=:id"),
                {"id": goal},
            ).scalar_one()
        earned = anchor + timedelta(seconds=period * (floor + 1))
        time.sleep(max(0, (earned - datetime.now(UTC)).total_seconds() + 0.1))
        request = {"operation": "renew_goal", "goalId": goal}
        assert h.call(
            request
            | {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "goal_renewal",
            }
        ) == {"interruptedBeforeTerminal": True}
        assert h.call({"operation": "goal_read", "goalId": goal}) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
        result = h.call(request)["renewal"]
        assert result["requestsBefore"] == {"ceiling": 2, "used": 0}
        assert result["requestsAfter"] == {"ceiling": 4, "used": 0}
        assert result["revisionsAfter"] == {"ceiling": 3, "used": 0}
        with h.operator.begin() as connection:
            retained = connection.execute(
                text("SELECT record FROM control.goal_renewals WHERE goal_id=:id"),
                {"id": goal},
            ).scalar_one()
        assert retained == result
        assert "private-renewal-policy" not in json.dumps(h.records())


def test_mandatory_goal_expiry_commits_when_the_relay_cannot_fit() -> None:
    with _harness("accounting_full_relay", custody_bytes=67108864, capture_accounting=True) as h:
        # Setup alone can take 19 s, and submission refuses a deadline in the past.
        deadline = datetime.now(UTC) + timedelta(seconds=40)
        first_goal = _setup(h, deadline=deadline.isoformat().replace("+00:00", "Z"))
        with h.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=:bytes"),
                {"bytes": 128 * 1048576 - 1024},
            )
        time.sleep(max(0, (deadline - datetime.now(UTC)).total_seconds() + 0.15))
        assert h.call({"operation": "goal_read", "goalId": first_goal}) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
        with h.operator.begin() as connection:
            state = connection.execute(
                text("SELECT record FROM control.goals WHERE goal_id=:id"),
                {"id": first_goal},
            ).scalar_one()
            gap = connection.execute(
                text("""
                    SELECT count(*) FROM control.recovery_accounting_gaps
                    WHERE family='goals' AND subject=:id
                """),
                {"id": first_goal},
            ).scalar_one()
        assert state["lifecycle"] == "expired"
        assert state["revision"] == 2
        assert datetime.fromisoformat(state["deadline"]) == deadline
        assert gap == 1
        assert h.call({"operation": "goal_evaluate", "goalId": first_goal}) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
