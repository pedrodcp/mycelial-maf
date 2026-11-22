"""Schema 80 keeps captured stable jobs retained across continuation (ticket 47 decision 4).

Before schema 80, ticket 31's launch, session and stop relays referenced
``worker_jobs(job_id)``. A checkpoint continuation replaces the task's current
job in place, which those foreign keys refused once a captured first job
existed. These tests exercise the real forward migration from schema 79 and a
control backup round trip at schema 80, with the exact continuation upsert SQL.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import secrets
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError

from mycelial.services import database
from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import provision_database
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_retention_postgres import retained_owner
from tools.identity_fixture import write_private

__all__ = ["environment", "retained_owner"]
pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_SESSION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL session-capture schema qualification",
    ),
]

# The exact replacement SQL of WorkerStore._prepare's continuation branch.
_CONTINUATION_UPSERT = text(
    "INSERT INTO control.worker_jobs VALUES "
    "(:job,:task,:holder,1,:sha,true,CAST(:record AS jsonb),"
    "CAST(:session AS jsonb),:result,:delete_by) "
    "ON CONFLICT (task_id) DO UPDATE SET job_id=excluded.job_id,"
    "holder=excluded.holder,coordinator_generation=excluded.coordinator_generation,"
    "session_sha256=excluded.session_sha256,session_active=excluded.session_active,"
    "job=excluded.job,session=excluded.session,result_id=excluded.result_id,"
    "delete_by=excluded.delete_by"
)


def _captured_first_job(connection: Connection, owner: str) -> dict[str, Any]:
    """Insert a stopped, revoked first job with its retained ticket 31 launch relay."""
    task, job, transaction = uuid4(), uuid4(), uuid4()
    now = datetime.now(UTC)
    record = {"taskRef": {"agentId": owner, "taskId": str(task)}, "revision": 3}
    connection.execute(
        text(
            "INSERT INTO control.work_tasks(task_id,requester_id,request_id,input_received,"
            "record) VALUES(:task,:requester,:request,false,CAST(:record AS jsonb))"
        ),
        {"task": task, "requester": uuid4(), "request": uuid4(), "record": json.dumps(record)},
    )
    old_job = {"jobId": str(job), "generation": 1, "state": "stopped"}
    old_session = {"jobId": str(job), "generation": 1, "state": "revoked"}
    connection.execute(
        text(
            "INSERT INTO control.worker_jobs VALUES (:job,:task,:holder,1,:sha,false,"
            "CAST(:record AS jsonb),CAST(:session AS jsonb),:result,:delete_by)"
        ),
        {
            "job": job,
            "task": task,
            "holder": uuid4(),
            "sha": hashlib.sha256(secrets.token_bytes(16)).hexdigest(),
            "record": json.dumps(old_job),
            "session": json.dumps(old_session),
            "result": uuid4(),
            "delete_by": now + timedelta(hours=1),
        },
    )
    connection.execute(
        text(
            "INSERT INTO control.recovery_worker_launches VALUES"
            "(:task,:job,:transaction,CAST(:capsule AS jsonb),CAST(:intent AS jsonb),NULL)"
        ),
        {
            "task": task,
            "job": job,
            "transaction": transaction,
            "capsule": json.dumps(
                {
                    "kind": "worker_launch_claimed",
                    "taskRef": {"agentId": owner, "taskId": str(task)},
                    "jobId": str(job),
                    "intentHash": "a" * 64,
                }
            ),
            "intent": json.dumps(
                {"phase": "intent", "transactionId": str(transaction), "recordHash": "a" * 64}
            ),
        },
    )
    return {"task": task, "job": job, "old_job": old_job, "old_session": old_session}


def _continue(connection: Connection, seeded: dict[str, Any]) -> UUID:
    """Run the continuation upsert for the seeded task and return the new job ID."""
    job = uuid4()
    connection.execute(
        _CONTINUATION_UPSERT,
        {
            "job": job,
            "task": seeded["task"],
            "holder": uuid4(),
            "sha": hashlib.sha256(secrets.token_bytes(16)).hexdigest(),
            "record": json.dumps({"jobId": str(job), "generation": 2, "state": "starting"}),
            "session": json.dumps({"jobId": str(job), "generation": 2, "state": "active"}),
            "result": uuid4(),
            "delete_by": datetime.now(UTC) + timedelta(hours=1),
        },
    )
    return job


def _archive(connection: Connection, seeded: dict[str, Any], **changes: Any) -> None:
    connection.execute(
        text(
            "INSERT INTO control.worker_history "
            "VALUES (:job,:task,CAST(:record AS jsonb),CAST(:session AS jsonb))"
        ),
        {
            "job": seeded["job"],
            "task": seeded["task"],
            "record": json.dumps(changes.get("job", seeded["old_job"])),
            "session": json.dumps(seeded["old_session"]),
        },
    )


def _refused(connection: Connection, code: str, action: Any) -> None:
    savepoint = connection.begin_nested()
    with pytest.raises(DBAPIError, match=code):
        action()
    savepoint.rollback()


def test_upgrade_replaces_worker_job_foreign_keys_with_the_archive_guard(
    retained_owner: Environment,
) -> None:
    """Exercise the real forward migration from schema 79 with a captured first job."""
    fixture = retained_owner.fixture
    suffix = f"session_fk_{uuid4().hex[:12]}"
    runtime_password = fixture.directory / f"{suffix}.runtime.password"
    migrator_password = fixture.directory / f"{suffix}.migrator.password"
    write_private(runtime_password, secrets.token_urlsafe(32))
    write_private(migrator_password, secrets.token_urlsafe(32))
    runtime = fixture.operator_settings().model_copy(
        update={
            "name": f"service_{suffix}",
            "role": f"runtime_{suffix}",
            "password_file": str(runtime_password),
        }
    )
    migrator = runtime.model_copy(
        update={"role": f"migrator_{suffix}", "password_file": str(migrator_password)}
    )
    provision_database(fixture.operator_settings(), runtime, migrator)
    operator = create_pool(migrator, 1, control=False)
    owner = str(uuid4())
    try:
        with operator.begin() as connection:
            connection.execute(text("CREATE SCHEMA control"))
            connection.execute(text("REVOKE ALL ON SCHEMA control FROM PUBLIC"))
            config = Config()
            config.set_main_option(
                "script_location", str(Path(database.__file__).with_name("migrations"))
            )
            config.attributes["connection"] = connection
            command.upgrade(config, "0079_child_changes")
            seeded = _captured_first_job(connection, owner)
            # Schema 79 refuses the continuation outright: the launch relay's
            # foreign key still references the job being replaced.
            _archive(connection, seeded)
            _refused(
                connection,
                "recovery_worker_launches_job_id_fkey",
                lambda: _continue(connection, seeded),
            )
            connection.execute(
                text("DELETE FROM control.worker_history WHERE job_id=:job"),
                {"job": seeded["job"]},
            )
        migrate(migrator)
        with operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT version_num FROM control.alembic_version")
                ).scalar_one()
                == "0080_session_changes"
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM pg_constraint "
                        "WHERE confrelid='control.worker_jobs'::regclass"
                    )
                ).scalar_one()
                == 0
            )
            # Without the identical stopped/revoked archive, replacement is refused.
            _refused(
                connection,
                "worker_job_replacement_unarchived",
                lambda: _continue(connection, seeded),
            )
            savepoint = connection.begin_nested()
            _archive(connection, seeded, job=seeded["old_job"] | {"generation": 9})
            with pytest.raises(DBAPIError, match="worker_job_replacement_unarchived"):
                _continue(connection, seeded)
            savepoint.rollback()
            # A captured job row is never deleted or truncated away.
            _refused(
                connection,
                "captured_worker_job_retained",
                lambda: connection.execute(text("DELETE FROM control.worker_jobs")),
            )
            _refused(
                connection,
                "captured_worker_job_retained",
                lambda: connection.execute(text("TRUNCATE control.worker_jobs CASCADE")),
            )
            _refused(
                connection,
                "worker_job_identity_immutable",
                lambda: connection.execute(
                    text("UPDATE control.worker_jobs SET task_id=:other"), {"other": uuid4()}
                ),
            )
            # The identical archive permits the replacement and keeps the relay.
            _archive(connection, seeded)
            continued = _continue(connection, seeded)
            assert (
                connection.execute(
                    text("SELECT job_id FROM control.worker_jobs WHERE task_id=:task"),
                    {"task": seeded["task"]},
                ).scalar_one()
                == continued
            )
            assert (
                connection.execute(
                    text("SELECT job_id FROM control.recovery_worker_launches WHERE task_id=:task"),
                    {"task": seeded["task"]},
                ).scalar_one()
                == seeded["job"]
            )
            # The insert check of the dropped foreign keys is kept: a relay names
            # its task's current job only.
            _refused(
                connection,
                "worker_job_reference_required",
                lambda: connection.execute(
                    text(
                        "INSERT INTO control.recovery_worker_stops VALUES"
                        "(:job,:task,:transaction,CAST(:capsule AS jsonb),"
                        "CAST(:intent AS jsonb),NULL)"
                    ),
                    {
                        "job": seeded["job"],
                        "task": seeded["task"],
                        "transaction": (transaction := uuid4()),
                        "capsule": json.dumps(
                            {
                                "kind": "worker_stopped",
                                "taskRef": {"agentId": owner, "taskId": str(seeded["task"])},
                                "jobId": str(seeded["job"]),
                                "intentHash": "b" * 64,
                            }
                        ),
                        "intent": json.dumps(
                            {
                                "phase": "intent",
                                "transactionId": str(transaction),
                                "recordHash": "b" * 64,
                            }
                        ),
                    },
                ),
            )
        # A repeated public upgrade is a no-op and keeps the replaced job.
        migrate(migrator)
        with operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT job_id FROM control.worker_jobs WHERE task_id=:task"),
                    {"task": seeded["task"]},
                ).scalar_one()
                == continued
            )
    finally:
        operator.dispose()


def test_backup_round_trip_keeps_the_archived_captured_job_and_its_continuation(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """Export schema 80 after a continuation and read it back with the restore reader."""
    from mycelial.services.backup_decryption import QuarantineArchiveMetadata
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.restore_records import ControlRecordReader

    e = retained_owner
    with e.operator.begin() as connection:
        seeded = _captured_first_job(connection, e.settings.instance_id)
        _archive(connection, seeded)
        continued = _continue(connection, seeded)
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    with StreamingSnapshot(
        exporter,
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=lock_file,
    ) as snapshot:
        chunks = list(snapshot.iter_chunks())
        header = snapshot.header
        bindings = len(snapshot.configuration_bindings)
    assert header["schemaRevision"] == "0080_session_changes"
    assert header["tableSetVersion"] == "agent-control-v80"
    stream = b"".join(chunks)
    # Local relay state, including session relays and gaps, is never exported.
    assert b"recovery_session_changes" not in stream and b"session_changed" not in stream
    metadata = QuarantineArchiveMetadata(
        backup_id=uuid4(),
        authority_kind="agent",
        authority_id=e.settings.instance_id,
        created_at=datetime.fromisoformat(header["createdAt"]),
        delete_by=datetime.fromisoformat(header["deleteBy"]),
        schema_revision=header["schemaRevision"],
        table_set_version=header["tableSetVersion"],
        build_version=header["buildVersion"],
        control_content_sha256=hashlib.sha256(stream).hexdigest(),
        ciphertext_sha256=hashlib.sha256(b"opaque authenticated cipher fixture").hexdigest(),
        configuration_bindings_sha256=header["configurationBindingsSha256"],
        configuration_binding_count=bindings,
    )
    reader = ControlRecordReader(metadata)
    records = list(reader.iter_records(chunks))
    history = [row for family, row in records if family == "worker_history"]
    jobs = [row for family, row in records if family == "worker_jobs"]
    assert [row["job_id"] for row in history if row["task_id"] == str(seeded["task"])] == [
        str(seeded["job"])
    ]
    assert [row["job_id"] for row in jobs if row["task_id"] == str(seeded["task"])] == [
        str(continued)
    ]
