"""Capture root goal_work controls (ticket 46 N4) through the installed owner API.

Requires the real goal/work rig with child capture enabled on the root agent. The
``capture_root_child`` environment option asks the shared rig to add the
``child`` scope to the root agent's recovery journal (owned by the PostgreSQL rig).
"""

from __future__ import annotations

import os
import platform
from uuid import UUID

import pytest
from sqlalchemy import text

from mycelial.services.settings import ServiceFault
from tests.integration.test_goal_controls_work import change, root_case
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHILD_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed goal/work services, TLS PostgreSQL and child custody",
    ),
]

CAPTURED = {
    "acceptance": 90,
    "candidates": 3,
    "planner": 10,
    "capture_root": True,
    "capture_root_child": True,
    "custody_bytes": 67108864,
}


def _relays(e: WorkEnvironment, action: UUID) -> list[tuple[str, bool]]:
    with e.disclosure.case[0].operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT capsule->'plan'->>'operation',terminal_receipt IS NOT NULL "
                "FROM control.recovery_child_changes "
                "WHERE family='goal_work' AND subject=:action ORDER BY ordinal"
            ),
            {"action": action},
        ).all()
    return [(row[0], row[1]) for row in rows]


def _gaps(e: WorkEnvironment, action: UUID) -> int:
    with e.disclosure.case[0].operator.begin() as connection:
        return int(
            connection.execute(
                text(
                    "SELECT count(*) FROM control.recovery_child_gaps "
                    "WHERE family='goal_work' AND subject=:action"
                ),
                {"action": action},
            ).scalar_one()
        )


def _action(e: WorkEnvironment, goal: UUID) -> UUID:
    with e.disclosure.case[0].operator.begin() as connection:
        return UUID(
            str(
                connection.execute(
                    text("SELECT action_id FROM control.work_attempts WHERE goal_id=:goal"),
                    {"goal": goal},
                ).scalar_one()
            )
        )


@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_goal_close_publishes_before_the_page_and_exact_reads_reuse_it(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    case = root_case(e, approval=True)
    try:
        assert case.planner.dispatch(case.plan_session, case.requester)["state"] == (
            "approval_required"
        )
        change(case, "suspend")
        action = _action(e, case.goal)
        rows = case.client.work(case.goal)["items"]
        assert rows[0]["withdrawalState"] == "confirmed"
        relays = _relays(e, action)
        assert relays and relays[-1] == ("goal_work_changed", True)
        # A repeated read records no new change and still requires the same proof.
        assert case.client.work(case.goal)["items"] == rows
        assert _relays(e, action) == relays
        with pytest.raises(ServiceFault, match="goal_request_closed|plan_step_closed"):
            case.planner.dispatch(case.plan_session, case.requester)
    finally:
        case.client.close()
        case.credentials.close()


@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_goal_close_commits_during_custody_outage_and_dependents_stay_denied(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    assert e.recovery_journal is not None
    case = root_case(e, approval=True)
    try:
        case.planner.dispatch(case.plan_session, case.requester)
        action = _action(e, case.goal)
        e.recovery_journal.pause_custodian()
        try:
            change(case, "suspend")
        finally:
            e.recovery_journal.resume_custodian()
        assert case.client.read(case.goal)["lifecycle"] == "suspended"
        assert _gaps(e, action) == 1
        # The gap keeps the pending proof explicit; dependents never trust the row.
        with pytest.raises(ServiceFault, match="journal_capture_pending"):
            case.client.work(case.goal)
        with pytest.raises(ServiceFault, match="goal_request_closed|journal_capture_pending"):
            case.planner.dispatch(case.plan_session, case.requester)
    finally:
        case.client.close()
        case.credentials.close()
