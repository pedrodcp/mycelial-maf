"""Apply current denials without treating an old archive as executable authority."""

from __future__ import annotations

import os
import platform
import secrets
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.backup_creation import create_backup
from mycelial.services.control_exports import StreamingSnapshot
from mycelial.services.database import create_pool
from mycelial.services.operator import provision_database
from mycelial.services.restore_quarantine import (
    RestoreSettings,
    inspect_restore,
    restore_backup,
    restore_status,
)
from tests.integration.test_backup_creation_postgres import creation_inputs
from tests.integration.test_policy_postgres import environment
from tools.human_fixture import HUMAN_CLIENT
from tools.identity_fixture import write_private
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_revocation_fixture import revocation_producers
from tools.restore_overlay_fixture import overlay_client

__all__ = ["creation_inputs", "environment"]
pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTORE_DENIALS_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed quarantine SDK, encrypted backup and independent custody",
    ),
]


def test_current_revocation_applies_without_releasing_unknown_work(
    creation_inputs: dict[str, Any], tmp_path: Path
) -> None:
    """A later real denial supplements immutable archive data; work remains quarantined."""
    inputs = creation_inputs
    e = inputs["environment"]
    journal = RecoveryJournalFixture.start(authority_id=e.settings.instance_id)
    try:
        job, session, holder = uuid4(), uuid4(), uuid4()
        now = datetime.now(UTC)
        future = now + timedelta(hours=1)
        with e.operator.begin() as connection:
            # Known synthetic control facts, not evidence that a worker launched
            # or that its process stopped. The overlay must preserve uncertainty.
            connection.execute(
                text(
                    "UPDATE control.coordinator SET holder=:holder,generation=7,"
                    "expires_at=:expires "
                    "WHERE singleton"
                ),
                {"holder": holder, "expires": future},
            )
            connection.execute(
                text("UPDATE control.work_capacity SET running=2,return_reserved=2 WHERE singleton")
            )
            connection.execute(
                text(
                    "INSERT INTO control.worker_jobs(job_id,task_id,holder,coordinator_generation,"
                    "session_sha256,session_active,job,session,result_id,delete_by) "
                    "VALUES(:job,:task,:holder,7,:digest,true,CAST(:record AS jsonb),"
                    "CAST(:session AS jsonb),:result,:expires)"
                ),
                {
                    "job": job,
                    "task": uuid4(),
                    "holder": holder,
                    "digest": "a" * 64,
                    "record": rfc8785.dumps({"jobId": str(job), "state": "running"}).decode(),
                    "session": rfc8785.dumps(
                        {
                            "sessionId": str(session),
                            "jobId": str(job),
                            "state": "active",
                            "issuedAt": now.isoformat(),
                            "expiresAt": future.isoformat(),
                        }
                    ).decode(),
                    "result": uuid4(),
                    "expires": future,
                },
            )
            connection.execute(
                text(
                    "UPDATE control.storage_usage SET control_bytes=control_bytes+8192 "
                    "WHERE singleton"
                )
            )
        with StreamingSnapshot(
            inputs["exporter"],
            configuration_seconds=e.settings.configuration_retention_seconds,
            lock_file=inputs["lock_file"],
        ) as snapshot:
            created = create_backup(
                snapshot,
                inputs["settings"],
                age_binary=inputs["age"],
                recipients=(inputs["recipient"],),
                signing_key_file=inputs["signing_key"],
                signing_key_id="creation-owner-2026",
            )
        operator_database = e.fixture.operator_settings().model_copy(
            update={"name": e.settings.database.name}
        )
        with revocation_producers(journal, operator_database, e.settings.database) as producer:
            journal.start_custodian()
            assert producer.revoke(e.fixture.issuer, "client", HUMAN_CLIENT, "compromised") == {
                "revoked": True
            }
        suffix = "denials_" + uuid4().hex[:12]
        reader_password, writer_password, ca = (
            tmp_path / "reader.password",
            tmp_path / "writer.password",
            tmp_path / "target-ca.crt",
        )
        write_private(reader_password, secrets.token_urlsafe(32))
        write_private(writer_password, secrets.token_urlsafe(32))
        write_private(ca, Path(e.settings.database.ca_file).read_bytes())
        reader = e.settings.database.model_copy(
            update={
                "name": suffix,
                "role": "reader_" + suffix,
                "password_file": str(reader_password),
                "ca_file": str(ca),
            }
        )
        writer = reader.model_copy(
            update={
                "role": "writer_" + suffix,
                "password_file": str(writer_password),
            }
        )
        provision_database(e.fixture.operator_settings(), reader, writer)
        settings = RestoreSettings(
            version=1,
            mode="quarantine",
            backup=inputs["settings"],
            age_binary=str(inputs["age"]),
            identity_file=str(inputs["identity"]),
            writer_database=writer,
            reader_database=reader,
            target_marker_file=str(tmp_path / "target-marker.json"),
        )
        imported = restore_backup(settings, UUID(created["backupId"]))
        archived_jobs = inspect_restore(settings, "worker_jobs")
        assert archived_jobs["items"][0]["session_active"] is True
        assert inspect_restore(settings, "identity_revocations")["items"] == []
        with overlay_client(journal, settings, tmp_path) as client:
            applied = client.apply()
            assert "error" not in applied, (
                "current independently retained denials cannot be applied"
            )
            report = applied["application"]
            assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
            assert report["appliedRevocations"] == 1
            assert any(
                signed["record"]["data"].get("kind") == "identity_revoked"
                and signed["record"]["data"]["issuer"] == e.fixture.issuer
                and signed["record"]["data"]["referenceKind"] == "client"
                and signed["record"]["data"]["reference"] == HUMAN_CLIENT
                for signed in applied["denials"]["items"]
            )
            assert report["revokedSessions"] == 1 and report["revokedCoordinatorClaims"] == 1
            assert report["appliedCheckpointRemovals"] == report["appliedMembershipChanges"] == 0
            assert report["expiredApprovals"] == report["expiredAllocations"] == 0
            # The current client denial disables exactly the restored principals of
            # that issuer/client; the immutable archived rows stay enabled.
            revoked_clients = [
                row
                for row in applied["rawPrincipals"]["items"]
                if row["issuer"] == e.fixture.issuer and row["client_id"] == HUMAN_CLIENT
            ]
            assert revoked_clients and all(row["enabled"] for row in revoked_clients)
            effective_principals = {
                row["principal_id"]: row for row in applied["principals"]["items"]
            }
            for row in applied["rawPrincipals"]["items"]:
                expected = row["enabled"] and row not in revoked_clients
                assert effective_principals[row["principal_id"]]["enabled"] is expected
            assert report["missingEvidenceScopes"]
            effective_job = applied["jobs"]["items"][0]
            assert effective_job["session_active"] is False
            assert effective_job["session"]["state"] == "revoked"
            assert effective_job["job"]["state"] == "running"
            assert applied["coordinator"]["items"][0]["holder"] is None
            assert applied["capacity"]["items"][0]["running"] == 2
            assert applied["capacity"]["items"][0]["return_reserved"] == 2
            repeated = client.apply()
            assert "error" not in repeated
            assert repeated["application"]["acceptedHeadSequence"] >= report["acceptedHeadSequence"]
            accepted = repeated["application"]
            journal.stop_custodian()
            assert client.apply() == {"error": "restore_journal_unavailable", "status": 503}
            # This separate process has no writer password, archive, source DB
            # credentials or backup keys. Inspection must not call custody.
            with overlay_client(journal, settings, tmp_path, reader_only=True) as reader_client:
                offline = reader_client.inspect()
            assert "error" not in offline
            assert offline["denials"] == repeated["denials"]
            assert offline["rawJobs"] == archived_jobs
            assert offline["jobs"] == repeated["jobs"]
            assert offline["jobs"]["items"][0]["session_active"] is False
            assert offline["jobs"]["items"][0]["session"]["state"] == "revoked"
            assert offline["jobs"]["items"][0]["job"]["state"] == "running"
            assert offline["coordinator"]["items"][0]["holder"] is None
            assert offline["capacity"]["items"][0]["running"] == 2
            assert offline["capacity"]["items"][0]["return_reserved"] == 2
            assert offline["acceptedFloor"] == {
                "head_sequence": accepted["acceptedHeadSequence"],
                "head_hash": accepted["acceptedHeadHash"],
                "checkpoint_revision": accepted["checkpointRevision"],
            }
            reader_pool = create_pool(reader, 1, control=False)
            try:
                for statement in (
                    "DELETE FROM quarantine.recovery_state",
                    "DELETE FROM quarantine.recovery_records",
                ):
                    with pytest.raises(DBAPIError) as mutation:
                        with reader_pool.begin() as connection:
                            connection.execute(text(statement))
                    assert getattr(mutation.value.orig, "sqlstate", None) == "42501"
            finally:
                reader_pool.dispose()
            journal.start_custodian()
            resumed = client.apply()
            assert "error" not in resumed
            assert resumed["denials"] == repeated["denials"]
            resumed_report = resumed["application"]
            assert resumed_report["appliedRevocations"] == 1
            assert resumed_report["acceptedHeadSequence"] == accepted["acceptedHeadSequence"]
            assert resumed_report["acceptedHeadHash"] == accepted["acceptedHeadHash"]
            assert resumed_report["checkpointRevision"] >= accepted["checkpointRevision"]
            assert resumed_report["ready"] is resumed_report["dispatchAllowed"] is False
            assert resumed_report["egressAllowed"] is False
            assert resumed["jobs"] == offline["jobs"]
            assert resumed["coordinator"] == offline["coordinator"]
            assert resumed["capacity"] == offline["capacity"]
        assert inspect_restore(settings, "worker_jobs") == archived_jobs
        status = restore_status(settings)
        assert status["state"] == imported["state"] == "quarantined"
        assert status["ready"] is status["dispatchAllowed"] is status["egressAllowed"] is False
    finally:
        journal.close()
