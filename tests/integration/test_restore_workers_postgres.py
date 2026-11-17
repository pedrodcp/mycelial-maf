"""Recover actual launch controls while revoking authority and retaining unknown execution."""

from __future__ import annotations

import os
import platform
import secrets
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from mycelial.services.database import create_pool
from mycelial.services.recovery_baseline import FencedBaseline, capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from mycelial.services.settings import ServiceSettings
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
from tools.recovery_baseline_fixture import install_captured_baseline
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_worker_session_fixture import wait_session_driver
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import overlay_client
from tools.restore_snapshot_fixture import fail_projection_commit, restore_snapshot_target

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_WORKER_REPLAY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed supervisor launch SDK, TLS PostgreSQL and independent custody",
    ),
]


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 120,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "capture_provider_backup": True,
        }
    ],
    indirect=True,
)
def test_confirmed_launch_restores_task_job_and_holds_without_starting_worker(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None and e.provider_archive is not None
    archive, exporter = e.provider_archive
    baseline: FencedBaseline | None = None
    target = None

    def capture(settings: ServiceSettings, directory: Path) -> FencedBaseline:
        fixture.docker("stop", "--time", "1", e.container)
        checkpoint = JournalCheckpoint.model_validate(
            journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        )
        journal.stop_custodian()
        directory.mkdir(mode=0o700)
        return capture_fenced_baseline(
            operator=fixture.operator_settings(),
            exporter=exporter,
            authority=AuthorityRef(kind="agent", id=settings.instance_id),
            checkpoint=checkpoint,
            directory=directory,
            enrollment_id=uuid4(),
        )

    def before_launch(settings: ServiceSettings, _task: UUID) -> None:
        nonlocal baseline
        baseline = capture(settings, tmp_path / "baseline")
        install_captured_baseline(journal, baseline)
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for source in registry["authorities"][0]["sources"]:
            if source["role"] == "reader":
                source["scopes"] = [
                    "accounting",
                    "action",
                    "child",
                    "deletion",
                    "delivery",
                    "fencing",
                    "revocation",
                    "session",
                ]
        journal.replace_registry(registry)
        journal.start_custodian()
        # Resume only this disposable original source, before any worker lease.
        operator = create_pool(fixture.operator_settings(), 1, control=False)
        try:
            with operator.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
                name = connection.dialect.identifier_preparer.quote(settings.database.name)
                connection.exec_driver_sql(  # noqa: S608 -- provisioned dialect-quoted name.
                    f"ALTER DATABASE {name} ALLOW_CONNECTIONS true"
                )
        finally:
            operator.dispose()

    try:
        settings, task = prepared_session_driver(
            e,
            "launch_only",
            accept_seconds=120,
            input_seconds=140,
            complete_seconds=220,
            before_launch=before_launch,
        )
        boundary = wait_session_driver(fixture, e.container, boundary=True)
        assert boundary["phase"] == "launch_acknowledged", boundary
        assert baseline is not None
        prefix = read_restore_prefix(journal)
        launches = [
            item["record"]["data"]
            for item in prefix["records"]
            if item["record"]["phase"] == "commit"
            and item["record"]["data"].get("kind") == "worker_launch_claimed"
        ]
        assert len(launches) == 1
        cap = launches[0]
        # A second genuine export is an independent source oracle only. It is
        # never registered as the replay baseline or substituted for the first.
        observed = capture(settings, tmp_path / "observed-source")
        source_rows = list(observed.iter_records())
        job = next(row for family, row in source_rows if family == "worker_jobs")
        task_row = next(row for family, row in source_rows if family == "work_tasks")
        request = next(row for family, row in source_rows if family == "work_requests")
        capacity = next(row for family, row in source_rows if family == "work_capacity")
        storage = next(row for family, row in source_rows if family == "storage_usage")
        assert job["job"] == boundary["job"] and job["task_id"] == str(task)
        baseline.path.unlink()
        observed.path.unlink()
        journal.start_custodian()
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        restore_root = tmp_path / "restore"
        restore = restore_snapshot_target(target, archive, restore_root)
        with overlay_client(journal, restore, restore_root) as client:
            projected = client.snapshot()
            assert "error" not in projected, projected
            jobs = projected["projectedJobs"]["items"]
            assert len(jobs) == 1, "confirmed worker launch missing from restored controls"
            recovered = jobs[0]
            for key in ("job_id", "task_id", "holder", "coordinator_generation", "result_id"):
                assert recovered[key] == job[key]
            assert recovered["job"] == boundary["job"]
            assert recovered["session_sha256"] is None
            assert recovered["session_active"] is False
            assert recovered["session"]["state"] == "revoked"
            assert recovered["session"]["sessionId"] == job["session"]["sessionId"]
            assert datetime.fromisoformat(
                recovered["session"]["expiresAt"]
            ) <= datetime.fromisoformat(job["session"]["expiresAt"])
            assert projected["projectedTasks"]["items"] == [task_row]
            assert projected["projectedRequests"]["items"] == [request]
            assert projected["projectedCapacity"]["items"] == [capacity]
            assert capacity["running"] == capacity["return_reserved"] == 1
            assert projected["projectedStorage"]["items"] == [storage]
            assert cap["controls"]["job"] == boundary["job"]
            assert "schemaValidation" not in cap["controls"]["afterTask"]["record"]
            assert "resultValidation" not in cap["controls"]["afterTask"]["record"]
            assert "session_sha256" not in cap["controls"]
            report = projected["projectionStatus"]
            assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
            assert task_row["record"]["executionObservation"]["state"] == "unknown"
            with fail_projection_commit(restore):
                assert client.snapshot().get("error") == "restore_projection_unavailable"
                with overlay_client(journal, restore, restore_root, reader_only=True) as reader:
                    assert reader.inspect_snapshot()["projectedJobs"] == projected["projectedJobs"]
            assert (
                client.snapshot()["projectionStatus"]["projectionRoot"] == report["projectionRoot"]
            )
        journal.stop_custodian()
        with overlay_client(journal, restore, restore_root, reader_only=True) as reader:
            assert reader.inspect_snapshot()["projectedJobs"] == projected["projectedJobs"]
            assert reader.inspect_snapshot()["projectedCapacity"] == projected["projectedCapacity"]
    finally:
        # Source remains fenced until disposable fixture teardown; no old lease
        # or worker channel is resumed through a lost coordinator generation.
        if target is not None:
            target.close()
