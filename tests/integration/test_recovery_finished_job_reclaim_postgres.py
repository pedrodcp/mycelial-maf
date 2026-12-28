"""Replace the relays of a finished worker job with one marker (ticket 62).

The real installed supervisor driver (``tools/recovery_session_continuation_fixture.py``)
runs each source step against real PostgreSQL and the provider's independent
custody. These cases need the Docker service rig and set
``MYCELIAL_RECOVERY_SESSION_INTEGRATION=1``.
"""

from __future__ import annotations

import os
import platform
import time
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError

from mycelial.services.operator import configure_retention
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tests.integration.test_recovery_session_continuation_postgres import driver_result
from tests.integration.test_recovery_worker_session_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_recovery_worker_session_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_recovery_worker_session_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_recovery_worker_session_postgres import prepared_session_driver
from tests.integration.test_recovery_worker_session_postgres import (
    work_environment as work_environment,
)
from tests.integration.test_work_postgres import WorkEnvironment
from tools.recovery_worker_session_fixture import release_session_boundary, wait_session_driver

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_SESSION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real PostgreSQL, the installed supervisor and independent custody",
    ),
]

_ENVIRONMENT = {
    "acceptance": 60,
    "candidates": 3,
    "capture_provider": True,
    "capture_provider_worker": True,
    "capture_provider_checkpoint": True,
    "custody_bytes": 67108864,
}
MARKER = 2048
SMALL, LAUNCH = 24576, 98304
CONFLICT = ["worker_launch_evidence_conflict", 409]


def _check_running(steps: list[list[int]], checkpoints: int) -> None:
    """A job without its stop relay loses only its superseded channel generation."""
    whole, latest = [0, 1, 2, checkpoints, 0], [0, 1, 1, checkpoints, 0]
    assert [step[:5] for step in steps] == [whole] * 3 + [latest] * 2


def _check_steps(steps: list[list[int]], checkpoints: int) -> None:
    """The marker comes first, then each kind frees its own relays."""
    counts = [step[:5] for step in steps]
    assert counts == [
        [1, 1, 1, checkpoints, 0],
        [0, 1, 1, checkpoints, 1],
        [0, 0, 1, checkpoints, 1],
        [0, 0, 0, checkpoints, 1],
        [0, 0, 0, 0, 1],
    ]
    used = [step[5] for step in steps]
    assert [before - after for before, after in zip(used, used[1:], strict=False)] == [
        SMALL - MARKER,
        LAUNCH,
        SMALL,
        checkpoints * SMALL,
    ]


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_completed_job_keeps_only_its_marker_after_its_checkpoint_is_removed(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, _ = prepared_session_driver(e, "finished_job_reclaim")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary.get("phase") == "finished", boundary
    job = UUID(boundary["jobId"])
    _check_rules(e, job)
    with e.operator.begin() as connection:
        configure_retention(
            connection, settings.model_copy(update={"knowledge_retention_seconds": 1})
        )
    time.sleep(2)
    release_session_boundary(fixture, e.container)
    result = driver_result(e)
    _check_running(result["beforeStop"], checkpoints=1)
    # A finished job with saved state keeps each relay.
    assert [step[:5] for step in result["whileSaved"]] == [[1, 1, 1, 1, 0]] * 5
    _check_steps(result["reclaimed"], checkpoints=1)
    _check_finished(e, result, job, "worker_stopped", "completed")


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_reconciled_job_keeps_only_its_marker_and_accepts_an_exact_retry(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    prepared_session_driver(e, "reconciled_job_reclaim")
    result = driver_result(e)
    _check_running(result["beforeStop"], checkpoints=0)
    _check_steps(result["reclaimed"], checkpoints=0)
    _check_finished(e, result, UUID(result["jobId"]), "worker_stop_reconciled", "cancelled")
    assert result["otherWorker"] == ["worker_reconciliation_evidence_conflict", 409]


def _check_finished(
    e: WorkEnvironment, result: dict[str, object], job: UUID, kind: str, lifecycle: str
) -> None:
    """The guards read the marker, and the marker and its job row stay as they are."""
    assert result["checksBefore"] == result["checksAfter"]
    assert result["lifecycle"] == result["readAfterAcceptance"] == lifecycle
    assert result["acceptances"] == 0
    assert result["jobRoot"] == CONFLICT
    assert result["guard"] is not None and result["unchanged"] is True
    with e.operator.begin() as connection:
        facts, size = connection.execute(
            text("""
                SELECT facts,octet_length(facts::text) FROM control.recovery_relay_tombstones
                WHERE relay_kind='worker_stop' AND subject=:job
            """),
            {"job": job},
        ).one()
        assert facts["kind"] == kind and size <= 512
        for statement in (
            "UPDATE control.worker_jobs SET session_active=true WHERE job_id=:job",
            "DELETE FROM control.worker_jobs WHERE job_id=:job",
        ):
            nested = connection.begin_nested()
            with pytest.raises(DBAPIError, match="captured_worker_job_retained"):
                connection.execute(text(statement), {"job": job})
            nested.rollback()


def _check_rules(e: WorkEnvironment, job: UUID) -> None:
    """The delete step checks each rule itself; without a spoiled row it accepts."""
    drop = "DELETE FROM control.recovery_worker_checkpoints WHERE job_id=:job"
    spoils = {
        "none": "SELECT 1",
        "active": "UPDATE control.worker_jobs SET session_active=true WHERE job_id=:job",
        "open": """
            UPDATE control.work_tasks SET record=jsonb_set(record,'{lifecycle}','"open"')
        """,
        "reserved": "UPDATE control.work_requests SET reserved=true",
        "launch-unpublished": """
            UPDATE control.recovery_worker_launches SET terminal_receipt=NULL WHERE job_id=:job
        """,
        "generation-unpublished": """
            UPDATE control.recovery_worker_sessions SET terminal_receipt=NULL WHERE job_id=:job
        """,
        "gap": """
            INSERT INTO control.recovery_session_gaps(family,subject,first_change_id)
            VALUES('worker_jobs',:job,gen_random_uuid())
        """,
    }
    tables = (
        "worker_jobs",
        "work_tasks",
        "work_requests",
        "recovery_worker_launches",
        "recovery_worker_sessions",
        "recovery_worker_checkpoints",
        "recovery_session_gaps",
    )

    def spoil(connection: Connection, statement: str) -> None:
        for table in tables:
            connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
        connection.execute(text(statement), {"job": job} if ":job" in statement else {})
        for table in tables:
            connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")

    def save(connection: Connection, kind: str, key: UUID, record_hash: str) -> dict[str, object]:
        batch = {"kind": kind, "keys": [key], "hashes": [record_hash], "operation": uuid4()}
        connection.execute(SAVE, batch)
        return batch

    with e.operator.begin() as connection:
        rows = {
            kind: connection.execute(
                text(
                    f"SELECT {key},terminal_receipt->>'recordHash' "  # noqa: S608 -- fixed SQL.
                    f"FROM control.{table} WHERE job_id=:job LIMIT 1"
                ),
                {"job": job},
            ).one()
            for kind, key, table in (
                ("worker_stop", "job_id", "recovery_worker_stops"),
                ("worker_launch", "job_id", "recovery_worker_launches"),
                ("worker_checkpoint", "checkpoint_id", "recovery_worker_checkpoints"),
            )
        }
        # Without the marker, or with saved state, each kind is refused.
        for kind, (key, record_hash) in rows.items():
            nested = connection.begin_nested()
            batch = save(connection, kind, key, record_hash)
            _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
            nested.rollback()
        for name, statement in spoils.items():
            outer = connection.begin_nested()
            spoil(connection, drop)
            spoil(connection, statement)
            batch = save(connection, "worker_stop", *rows["worker_stop"])
            if name == "none":
                assert [item[1] for item in connection.execute(RECLAIM, batch)] == [SMALL - MARKER]
            else:
                _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
            outer.rollback()
