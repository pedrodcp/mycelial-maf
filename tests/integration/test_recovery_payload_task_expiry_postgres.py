"""Expire deferred task metadata from its first request clock without private input or custody."""

from __future__ import annotations

import os
import platform
import time
from datetime import datetime
from inspect import unwrap
from uuid import UUID

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_provider_acceptance_postgres import published_decision
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment

authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_PAYLOAD_TASK_EXPIRY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed work provider, actual OAuth/TLS peers, and custody",
    ),
]


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "provider_acceptance_fault": "without_worker_poll",
        }
    ],
    indirect=True,
)
def test_deferred_metadata_preserves_request_clock_and_expires_without_custody(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    task = UUID(decision["taskRef"]["taskId"])
    with e.operator.begin() as connection:
        plans = connection.execute(
            text(
                "SELECT record_kind,bound_plan FROM control.recovery_retention_records "
                "WHERE record_kind IN ('work_request','task_input') ORDER BY record_kind"
            )
        ).all()
        assert len(plans) == 2
        first = {
            row.record_kind: datetime.fromisoformat(row.bound_plan["collectedAt"]) for row in plans
        }
        assert connection.execute(
            text(
                "SELECT input_received,input_collected_at FROM control.work_tasks WHERE task_id=:id"
            ),
            {"id": task},
        ).one() == (False, None)
    time.sleep(1.1)
    journal.pause_custodian()
    try:
        with e.operator.begin() as connection:
            connection.execute(text("UPDATE control.retention_policy SET input_seconds=1"))
        deadline = time.monotonic() + 4
        while True:
            with e.operator.begin() as connection:
                state = connection.execute(
                    text("SELECT record->>'lifecycle' FROM control.work_tasks WHERE task_id=:id"),
                    {"id": task},
                ).scalar_one()
                pending = connection.execute(
                    text("SELECT pending FROM control.work_capacity")
                ).scalar_one()
            if state == "expired" or time.monotonic() >= deadline:
                break
            time.sleep(0.1)
        assert (first["task_input"] == first["work_request"], state, pending) == (
            True,
            "expired",
            0,
        )
    finally:
        journal.resume_custodian()
