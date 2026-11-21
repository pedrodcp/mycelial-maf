"""Keep one charged periodic occurrence stable across source rollback."""

from __future__ import annotations

import os
import platform
from datetime import timedelta
from uuid import UUID, uuid4, uuid5

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_payload_planning_postgres import _setup

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires the installed controller, TLS PostgreSQL, and independent custody",
    ),
]


def test_due_watch_retry_and_wake_require_the_original_quota() -> None:
    with _harness("watch_quota_retry", custody_bytes=67108864, capture_accounting=True) as h:
        first = _setup(h)
        definition = h.call({"operation": "goal_read", "goalId": first})["goalTypeRef"]
        second = str(uuid4())
        new_goal = h.call(
            {
                "operation": "goal_submit",
                "body": {
                    "commandId": str(uuid4()),
                    "goalId": second,
                    "goalTypeRef": definition,
                },
            }
        )
        assert new_goal["lifecycle"] == "active", new_goal
        for goal in (first, second):
            assert h.call({"operation": "goal_watch", "goalId": goal, "intervalSeconds": 600}) == {
                "watched": True
            }

        # Set only the disposable watches' maturity. The installed controller
        # still owns every selection, mutation, quota transition and recovery.
        mature = text("""
            UPDATE control.goal_watches SET due_at=clock_timestamp()-interval '1 second'
            WHERE goal_id=:goal RETURNING due_at
        """)
        read_due = text("SELECT due_at FROM control.goal_watches WHERE goal_id=:goal")
        evaluations = text("""
            SELECT goal_id::text,evaluation_id::text,state,quota_operation_id::text
            FROM control.goal_evaluations ORDER BY created_at,evaluation_id
        """)
        with h.operator.begin() as connection:
            first_due = connection.execute(mature, {"goal": first}).scalar_one()
        tick = {"operation": "goal_tick", "goalId": first}
        assert h.call(tick | {"interruptAfterAccountingIntent": "storage_adjustment"}) == {
            "interruptedAfterAccountingIntent": True
        }
        # Reconfiguration changes the interval used for the next occurrence.
        # The existing slot retains the clock that identifies its signed intent.
        assert h.call({"operation": "goal_watch", "goalId": first, "intervalSeconds": 900}) == {
            "watched": True
        }
        with h.operator.begin() as connection:
            assert connection.execute(evaluations).all() == []
            assert connection.execute(read_due, {"goal": first}).scalar_one() == first_due
            second_due = connection.execute(mature, {"goal": second}).scalar_one()
        assert first_due < second_due

        interrupted_terminal = {
            "interruptBeforeTerminal": True,
            "interruptAccountingOperation": "storage_adjustment",
        }
        assert h.call(tick | interrupted_terminal) == {"interruptedBeforeTerminal": True}
        with h.operator.begin() as connection:
            original = connection.execute(evaluations).one()
            assert original.goal_id == first and original.state == "pending"
            assert original.quota_operation_id == str(
                uuid5(UUID(first), f"goal-watch-due:{first_due.isoformat()}")
            )
            next_interval = connection.execute(
                text("""
                    SELECT w.due_at-e.created_at FROM control.goal_watches w
                    JOIN control.goal_evaluations e USING(goal_id) WHERE w.goal_id=:goal
                """),
                {"goal": first},
            ).scalar_one()
            assert next_interval >= timedelta(seconds=900)
            assert connection.execute(read_due, {"goal": second}).scalar_one() == second_due
            relay = connection.execute(
                text("""
                    SELECT terminal_receipt FROM control.recovery_accounting_changes
                    WHERE capsule#>>'{plan,ownerOperationId}'=:owner
                """),
                {"owner": original.quota_operation_id},
            ).scalar_one()
            assert relay is None
            connection.execute(
                text("""
                    UPDATE control.goal_watches SET due_at=clock_timestamp()+interval '10 minutes'
                    WHERE goal_id=:goal
                """),
                {"goal": second},
            )

        assert h.call(tick) == {"error": "journal_capture_pending", "status": 503}
        wake = {"operation": "goal_wake", "goalId": first}
        assert h.call(wake | interrupted_terminal) == {"interruptedBeforeTerminal": True}
        with h.operator.begin() as connection:
            assert connection.execute(evaluations).all() == [original]
        assert h.call(wake) == {"evaluationId": original.evaluation_id}
        assert h.call(tick) == {"evaluated": True}
        with h.operator.begin() as connection:
            final = connection.execute(evaluations).one()
            assert final.evaluation_id == original.evaluation_id and final.state == "done"
        records = [
            entry["record"]
            for entry in h.records()
            if entry["record"]["data"].get("plan", {}).get("ownerOperationId")
            == original.quota_operation_id
        ]
        assert [record["phase"] for record in records] == ["intent", "commit"]
        assert records[1]["data"]["after"]["controlCharged"] == 32768 + 1024
