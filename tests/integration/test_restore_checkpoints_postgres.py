"""Recover signed checkpoint controls while state bytes and execution stay unavailable."""

from __future__ import annotations

import os
import platform
import secrets
import time
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.database import create_pool
from mycelial.services.operator import configure_retention
from mycelial.services.recovery_baseline import FencedBaseline, capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from mycelial.services.settings import ServiceSettings
from tests.integration.test_recovery_worker_reconcile_postgres import RECONCILE_WORKER_SOURCE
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
from tools.recovery_worker_session_fixture import (
    WorkerSessionMode,
    release_session_boundary,
    wait_session_driver,
)
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import overlay_client
from tools.restore_snapshot_fixture import fail_projection_commit, restore_snapshot_target
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A67", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHECKPOINT_REPLAY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual installed worker/checkpoint SDK, TLS PG and independent custody",
    ),
]


@pytest.mark.parametrize("cut", ["before_creation", "after_sql", "removed_after_creation"])
@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 120,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "capture_provider_checkpoint": True,
            "capture_provider_backup": True,
        }
    ],
    indirect=True,
)
def test_checkpoint_replay_preserves_validated_metadata_and_held_bytes_without_state(
    work_environment: WorkEnvironment,
    cut: str,
    tmp_path: Path,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None and e.provider_archive is not None
    archive, exporter = e.provider_archive
    captured: FencedBaseline | None = None
    source_fenced = False
    target = None
    operator = create_pool(fixture.operator_settings(), 1, control=False)

    def set_source_database_connections_allowed(allowed: bool) -> None:
        nonlocal source_fenced
        with operator.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            name = connection.dialect.identifier_preparer.quote(e.settings.database.name)
            value = "true" if allowed else "false"
            connection.exec_driver_sql(  # noqa: S608 -- fixed value and provisioned quoted name.
                f"ALTER DATABASE {name} ALLOW_CONNECTIONS {value}"
            )
            source_fenced = not allowed
            if not allowed:
                connection.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname=:database AND pid<>pg_backend_pid()"
                    ),
                    {"database": e.settings.database.name},
                )

    def baseline(settings: ServiceSettings, _task: UUID) -> None:
        nonlocal captured, source_fenced
        # Stop this exact disposable runtime before fencing. An installed
        # worker/token is never resumed through a lost coordinator lease.
        fixture.docker("stop", "--time", "1", e.container)
        checkpoint = JournalCheckpoint.model_validate(
            journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        )
        journal.stop_custodian()
        directory = tmp_path / "baseline"
        directory.mkdir(mode=0o700)
        captured = capture_fenced_baseline(
            operator=fixture.operator_settings(),
            exporter=exporter,
            authority=AuthorityRef(kind="agent", id=settings.instance_id),
            checkpoint=checkpoint,
            directory=directory,
            enrollment_id=uuid4(),
        )
        source_fenced = True
        install_captured_baseline(journal, captured)
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            if registration["role"] == "reader":
                registration["scopes"] = [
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
        set_source_database_connections_allowed(True)

    try:
        after_baseline = cut in {"before_creation", "removed_after_creation"}
        mode: WorkerSessionMode = (
            "checkpoint_created" if after_baseline else "checkpoint_before_terminal"
        )
        settings, task = prepared_session_driver(
            e,
            mode,
            source=RECONCILE_WORKER_SOURCE,
            accept_seconds=120,
            input_seconds=140,
            complete_seconds=220,
            before_launch=baseline if after_baseline else None,
        )
        boundary = wait_session_driver(fixture, e.container, boundary=True)
        if after_baseline:
            assert boundary["phase"] == "checkpoint_acknowledged", boundary
            expected = boundary["checkpoint"]
        else:
            assert boundary["phase"] == "source_commit", boundary
            baseline(settings, task)
            assert captured is not None
            existing = [
                row for family, row in captured.iter_records() if family == "worker_checkpoints"
            ]
            assert len(existing) == 1
            expected = existing[0]["record"]
            e.container = start_service(
                fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
            )
        assert captured is not None
        baseline_rows = list(captured.iter_records())
        stored = [row for family, row in baseline_rows if family == "worker_checkpoints"]
        storage = next(row for family, row in baseline_rows if family == "storage_usage")
        capacity = next(row for family, row in baseline_rows if family == "work_capacity")
        deadline = time.monotonic() + 30
        while True:
            prefix = read_restore_prefix(journal)
            assert "error" not in prefix, prefix
            commits = [
                item["record"]["data"]
                for item in prefix["records"]
                if item["record"]["phase"] == "commit"
                and item["record"]["data"].get("kind") == "worker_checkpoint_created"
            ]
            if commits:
                break
            assert time.monotonic() < deadline, "original checkpoint terminal not published"
            time.sleep(0.1)
        assert len(commits) == 1
        cap = commits[0]
        assert cap["checkpointId"] == expected["checkpointId"]
        assert cap["stateSha256"] == expected["stateSha256"]
        removal = None
        if cut == "removed_after_creation":
            # Let the paused driver finish checkpointing first, as in the
            # source-side removal test; held state is not cleaned mid-boundary.
            release_session_boundary(fixture, e.container)
            assert wait_session_driver(fixture, e.container)["status"] == "checkpointed"
            # The session driver exits after checkpointing; the ordinary service
            # owns retention maintenance and removal publication.
            e.container = start_service(
                fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
            )
            # A genuine operator retention restriction lets the running service's
            # own maintenance remove the saved state and publish the observation.
            with e.operator.begin() as connection:
                configure_retention(
                    connection, settings.model_copy(update={"knowledge_retention_seconds": 1})
                )
            deadline = time.monotonic() + 150
            while removal is None:
                prefix = read_restore_prefix(journal)
                assert "error" not in prefix, prefix
                removal = next(
                    (
                        item["record"]["data"]
                        for item in prefix["records"]
                        if item["record"]["phase"] == "commit"
                        and item["record"]["data"].get("kind") == "worker_checkpoint_state_removed"
                    ),
                    None,
                )
                assert time.monotonic() < deadline, "checkpoint state removal not published"
                time.sleep(2)
            assert removal["checkpointId"] == cap["checkpointId"]
        # Preserve baseline reservations. Later worker transitions still remain
        # deferred; a validated snapshot is not supervisor stopping evidence.
        fixture.docker("stop", "--time", "1", e.container)
        set_source_database_connections_allowed(False)
        captured.path.unlink()
        journal.restart_custodian()
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        root = tmp_path / "target"
        restore = restore_snapshot_target(target, archive, root)
        with overlay_client(journal, restore, root) as client:
            projected = client.snapshot()
            assert "error" not in projected, projected
            records = projected["projectedCheckpoints"]["items"]
            assert len(records) == 1, "confirmed checkpoint control missing from recovery"
            row = records[0]
            assert row["record"] == expected
            assert row["checkpoint_id"] == expected["checkpointId"]
            assert row["job_id"] == cap["jobId"] and row["task_id"] == str(task)
            assert row["input_sha256"] == cap["inputSha256"]
            assert row["ledger_sha256"] == cap["ledgerSha256"]
            assert row["profile_sha256"] == cap["validatorRef"]["sha256"]
            # A later observed removal shortens the bound; it never extends it.
            bound = removal["deleteBy"] if removal is not None else cap["deleteBy"]
            assert datetime.fromisoformat(row["delete_by"]) == datetime.fromisoformat(bound)
            assert datetime.fromisoformat(row["delete_by"]) <= datetime.fromisoformat(
                cap["deleteBy"]
            )
            assert row["consumed"] is False
            assert row["source_ids"] == cap["sourceIds"]
            held = projected["projectedStorage"]["items"][0]
            if stored:
                assert removal is None
                assert row == stored[0]
                assert held == storage, "already-in-baseline checkpoint charged twice"
                assert projected["projectedCapacity"]["items"][0] == capacity
            else:
                assert held["control_bytes"] >= storage["control_bytes"] + 32768
                assert held["payload_bytes"] >= storage["payload_bytes"] + cap["stateBytes"]
                assert held["control_bytes"] == cap["afterStorage"]["controlBytes"]
                assert held["payload_bytes"] == cap["afterStorage"]["payloadBytes"]
            report = projected["projectionStatus"]
            assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
            assert projected["application"]["payloadsUnavailable"] is True
            assert projected["rawCheckpoints"]["items"] == []
            assert "saved" not in str(projected)
            with fail_projection_commit(restore):
                assert client.snapshot().get("error") == "restore_projection_unavailable"
                with overlay_client(journal, restore, root, reader_only=True) as reader:
                    assert (
                        reader.inspect_snapshot()["projectedCheckpoints"]
                        == projected["projectedCheckpoints"]
                    )
            assert (
                client.snapshot()["projectionStatus"]["projectionRoot"] == report["projectionRoot"]
            )
        journal.stop_custodian()
        with overlay_client(journal, restore, root, reader_only=True) as reader:
            assert (
                reader.inspect_snapshot()["projectedCheckpoints"]
                == projected["projectedCheckpoints"]
            )
            assert reader.inspect_snapshot()["projectedStorage"] == projected["projectedStorage"]
    finally:
        if source_fenced:
            set_source_database_connections_allowed(True)
        operator.dispose()
        if target is not None:
            target.close()
