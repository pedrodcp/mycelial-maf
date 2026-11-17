"""Capture a real control baseline only after excluding all source database writers."""

from __future__ import annotations

import os
import platform
import secrets
from contextlib import ExitStack
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from tools.human_fixture import HUMAN_CLIENT
from tools.identity_fixture import write_private
from tools.recovery_capture_fixture import acquire_as_producer, source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_revocation_fixture import revocation_producers
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import overlay_client
from tools.restore_snapshot_fixture import (
    create_snapshot_archive,
    fail_projection_commit,
    restore_snapshot_target,
)

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_BASELINE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real TLS PostgreSQL source fencing and independent custody",
    ),
]


def test_fenced_baseline_preserves_control_and_excludes_existing_and_new_source_connections(
    tmp_path: Path,
) -> None:
    journal = RecoveryJournalFixture.start()
    source = target = None
    runtime_pool = None
    clients = ExitStack()
    try:
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, migrator = source.provision(
            "baseline_source",
            owner=uuid4().int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        revocations = clients.enter_context(
            revocation_producers(journal, migrator, settings.database)
        )
        exporter_password = source.directory / "baseline-exporter.password"
        write_private(exporter_password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "baseline_exporter", "password_file": str(exporter_password)}
        )
        provision_backup_exporter(
            source.operator_settings().model_copy(update={"name": settings.database.name}),
            exporter,
        )
        archive = create_snapshot_archive(settings, exporter, tmp_path / "archive")
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        target_root = tmp_path / "target"
        restore = restore_snapshot_target(target, archive, target_root)
        straddled_revocation = revocations.revoke(
            source.issuer, "client", HUMAN_CLIENT, "compromised", interrupt_before_terminal=True
        )
        assert straddled_revocation.get("interruptedBeforeTerminal") is True
        with source_profile(journal, settings) as volume:
            interrupted = acquire_as_producer(journal, volume, interrupt_after_intent=True)
            assert interrupted["interruptedAfterIntent"] is True
            straddled = acquire_as_producer(journal, volume, interrupt_before_terminal=True)
            assert straddled.get("interruptedBeforeTerminal") is True, straddled
        checkpoint = JournalCheckpoint.model_validate(
            journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        )
        assert checkpoint.unresolvedCount == 3
        journal.stop_custodian()
        runtime_pool = create_pool(settings.database, 1, control=False)
        with runtime_pool.connect() as original_writer:
            assert original_writer.execute(text("SELECT 1")).scalar_one() == 1
            original_writer.rollback()
            # Import after genuine setup: the installed operator SDK owns the
            # fence and snapshot; the test never supplies a fabricated fence.
            from mycelial.services.recovery_baseline import (
                capture_fenced_baseline,
                read_fenced_baseline,
            )

            directory = tmp_path / "baseline"
            directory.mkdir(mode=0o700)
            captured = capture_fenced_baseline(
                operator=source.operator_settings(),
                exporter=exporter,
                authority=AuthorityRef(kind="agent", id=settings.instance_id),
                checkpoint=checkpoint,
                directory=directory,
                enrollment_id=uuid4(),
            )
            with pytest.raises(DBAPIError):
                original_writer.execute(text("SELECT 1"))
        runtime_pool.dispose()
        with pytest.raises(DBAPIError):
            with runtime_pool.connect() as rejected:
                rejected.execute(text("SELECT 1"))
        baseline = read_fenced_baseline(captured.path)
        assert baseline.manifest == captured.manifest
        assert baseline.file_sha256 == captured.file_sha256
        assert baseline.manifest.authorityRef == checkpoint.authorityRef
        assert baseline.manifest.headSequence == checkpoint.headSequence
        assert baseline.manifest.headHash == checkpoint.headHash
        assert baseline.manifest.fence.connectionsAllowed is False
        assert baseline.manifest.fence.otherConnections == 0
        assert baseline.manifest.fence.preparedTransactions == 0
        records = list(baseline.iter_records())
        original_revocations = [row for family, row in records if family == "identity_revocations"]
        assert len(original_revocations) == 1
        assert original_revocations[0]["recorded_at"] is not None
        instances = [row for family, row in records if family == "instance"]
        assert len(instances) == 1
        assert instances[0]["instance_id"] == settings.instance_id
        assert instances[0]["owner_id"] == settings.owner_id
        assert baseline.manifest.rows == len(records)
        assert all(family not in {"configuration_bodies", "payload"} for family, _ in records)
        # A baseline records existing control state; it grants no capture scope
        # or current execution permission and leaves the source fenced.
        assert baseline.manifest.coverageScopes == []
        from tools.recovery_baseline_fixture import fetch_baseline_as, install_captured_baseline

        install_captured_baseline(journal, captured)
        journal.start_custodian()
        enrolled = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert enrolled["baselineHash"] == captured.file_sha256
        assert enrolled["coverageScopes"] == [] and enrolled["stateRoot"] is None
        assert enrolled["unresolvedCount"] == checkpoint.unresolvedCount
        # Only the trusted source operator resumes this disposable source for a
        # real later owning mutation. This grants no restored execution or
        # capture-completeness claim; the baseline remains historical.
        operator_pool = create_pool(source.operator_settings(), 1, control=False)
        try:
            with operator_pool.connect().execution_options(isolation_level="AUTOCOMMIT") as admin:
                database_name = admin.dialect.identifier_preparer.quote(settings.database.name)
                admin.exec_driver_sql(  # noqa: S608 -- independently provisioned identifier, quoted.
                    f"ALTER DATABASE {database_name} ALLOW_CONNECTIONS true"
                )
        finally:
            operator_pool.dispose()
        with source_profile(journal, settings) as volume:
            later = acquire_as_producer(journal, volume)
            assert "error" not in later, later
        assert revocations.revoke(source.issuer, "client", HUMAN_CLIENT, "compromised") == {
            "revoked": True
        }
        # Publish the older root before the second real denial exists. Grant
        # only temporary reader disclosure; this enables no source/restored work.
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
        with overlay_client(journal, restore, target_root) as client:
            before_revocation = client.snapshot()
        assert "error" not in before_revocation, before_revocation
        assert before_revocation["projectedRevocations"]["items"] == original_revocations
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            if registration["role"] == "reader":
                registration["scopes"] = ["fencing", "revocation"]
        journal.replace_registry(registry)
        assert revocations.revoke(source.issuer, "issuer", source.issuer, "compromised") == {
            "revoked": True
        }
        assert revocations.revoke(source.issuer, "issuer", source.issuer, "compromised") == {
            "revoked": True
        }
        latest = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert latest["headSequence"] > enrolled["headSequence"]
        assert latest["unresolvedCount"] == 1
        source.destroy_database_volume()
        journal.restart_custodian()
        after_loss = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert after_loss["baselineHash"] == captured.file_sha256
        assert after_loss["headHash"] == latest["headHash"]
        assert after_loss["unresolvedCount"] == 1
        assert captured.path.stat().st_size > 1024
        captured.path.unlink()
        # Neither the source DB nor its operator staging copy is available.
        # Baseline records must now come only from independent custody.
        all_scopes = [
            "accounting",
            "action",
            "child",
            "deletion",
            "delivery",
            "fencing",
            "revocation",
            "session",
        ]
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            if registration["serviceId"] == journal.producer_service_id:
                registration["scopes"] = all_scopes
        journal.replace_registry(registry)
        # All scopes alone do not grant a producer the independent reader role.
        assert fetch_baseline_as(journal, "producer").get("error") == "journal_forbidden"
        assert fetch_baseline_as(journal).get("error") == "journal_forbidden"
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            if registration["role"] == "reader":
                registration["scopes"] = all_scopes
        journal.replace_registry(registry)
        fetched = fetch_baseline_as(journal)
        assert fetched.get("baselineHash") == captured.file_sha256, fetched
        assert fetched["fileSha256"] == captured.file_sha256
        assert fetched["rows"] == captured.manifest.rows
        assert fetched["instances"] == instances
        assert fetched["coverageScopes"] == [] and fetched["unresolvedCount"] == 1
        joined = fetch_baseline_as(journal, replay=True)
        assert joined.get("baselineHash") == captured.file_sha256, joined
        assert joined["acceptedHeadHash"] == latest["headHash"]
        pending = joined["pendingNow"]
        assert isinstance(pending, list) and len(pending) == 1
        at_baseline = joined["pendingAtBaseline"]
        assert isinstance(at_baseline, list) and len(at_baseline) == 3
        assert straddled["transactionId"] in at_baseline
        assert straddled["transactionId"] not in pending
        assert straddled_revocation["transactionId"] in at_baseline
        assert straddled_revocation["transactionId"] not in pending
        assert pending[0] in at_baseline
        suffix = joined["suffix"]
        assert isinstance(suffix, list)
        assert suffix[0]["record"]["phase"] == "commit"
        assert suffix[0]["record"]["transactionId"] == straddled["transactionId"]
        assert suffix[0]["record"]["previousHash"] == captured.manifest.headHash
        assert suffix[0]["record"]["data"]["holderId"] == straddled["holder"]
        assert suffix[0]["record"]["data"]["afterGeneration"] == straddled["generation"]
        assert joined["pinnedHeadHash"] == latest["headHash"]
        assert joined["floorDenials"] == ["restore_journal_unavailable"] * 2
        # A warm cache cannot excuse mismatched current operator metadata.
        # This changes no source state and supplies no new execution authority.
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        registry["authorities"][0]["baseline"]["fileBytes"] += 1
        journal.replace_registry(registry)
        denied_checkpoint = journal.sdk(
            "checkpoint", role="reader", challenge=secrets.token_hex(32)
        )
        assert denied_checkpoint.get("error") == "journal_unavailable"
        registry["registryRevision"] += 1
        registry["authorities"][0]["baseline"]["fileBytes"] -= 1
        journal.replace_registry(registry)
        journal.restart_custodian()
        repaired = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert repaired["baselineHash"] == captured.file_sha256
        with overlay_client(journal, restore, target_root) as client:
            with fail_projection_commit(restore):
                assert client.snapshot() == {
                    "error": "restore_projection_unavailable",
                    "status": 503,
                }
                with overlay_client(
                    journal, restore, target_root, reader_only=True
                ) as reader_client:
                    after_failure = reader_client.inspect_snapshot()
                assert after_failure["projectionStatus"] == {
                    **before_revocation["projectionStatus"],
                    "matchesAcceptedJournalHead": False,
                }
                assert (
                    after_failure["projectedRevocations"]
                    == before_revocation["projectedRevocations"]
                )
                assert (
                    after_failure["projectedCoordinator"]
                    == before_revocation["projectedCoordinator"]
                )
            projected = client.snapshot(
                stale_cursor=before_revocation["principalsPages"][0]["nextCursor"]
            )
            assert "error" not in projected, projected
            report = projected["application"]
            assert report["projectionRoot"] != before_revocation["application"]["projectionRoot"]
            assert report["matchesAcceptedJournalHead"] is True
            assert report["baselineHash"] == captured.file_sha256
            assert report["acceptedHeadHash"] == latest["headHash"]
            assert report["unresolvedCount"] == 1
            assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
            assert report["missingEvidenceScopes"]
            assert report["deferredTransitions"] == 0
            assert report["projectedRecords"] == captured.manifest.rows + 1
            assert projected["rawRevocations"]["items"] == []
            current_revocations = projected["projectedRevocations"]["items"]
            assert len(current_revocations) == 2
            assert original_revocations[0] in current_revocations
            assert {
                "issuer": source.issuer,
                "kind": "issuer",
                "reference": source.issuer,
                "recorded_at": None,
            } in current_revocations
            assert projected["rawCoordinator"]["items"][0]["generation"] == 0
            current = projected["projectedCoordinator"]["items"][0]
            expected = later["generation"] if later["acquired"] else straddled["generation"]
            assert current["generation"] == expected
            assert current["holder"] is None
            assert projected["projectedCapacity"]["items"][0]["running"] == 0
            first_page, next_page = projected["principalsPages"]
            assert (
                first_page["projectionRoot"]
                == next_page["projectionRoot"]
                == report["projectionRoot"]
            )
            assert first_page["items"] + next_page["items"] == [
                row for family, row in records if family == "principals"
            ]
            assert projected["wrongCursor"] == "restore_projection_changed"
            repeated = client.snapshot()
            assert repeated.get("application", {}).get("projectionRoot") == report["projectionRoot"]
            assert repeated["projectedRevocations"] == projected["projectedRevocations"]
            journal.stop_custodian()
            assert "error" in client.snapshot()
            with overlay_client(journal, restore, target_root, reader_only=True) as reader_client:
                offline = reader_client.inspect_snapshot()
            assert offline["projectionStatus"] == repeated["projectionStatus"]
            assert offline["projectedCoordinator"] == repeated["projectedCoordinator"]
            assert offline["projectedCapacity"] == repeated["projectedCapacity"]
            assert offline["projectedRevocations"] == repeated["projectedRevocations"]
            assert offline["rawCoordinator"] == projected["rawCoordinator"]
    finally:
        if runtime_pool is not None:
            runtime_pool.dispose()
        if source is not None:
            source.close()
        if target is not None:
            target.close()
        clients.close()
        journal.close()
