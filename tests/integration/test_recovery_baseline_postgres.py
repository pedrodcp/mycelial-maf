"""Capture a real control baseline only after excluding all source database writers."""

from __future__ import annotations

import json
import os
import platform
import secrets
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.policy import parse_policy_toml
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from mycelial.services.settings import ServiceFault
from tools.human_fixture import AUTOMATION_SUBJECT, HUMAN_CLIENT, HUMAN_SUBJECT
from tools.identity_fixture import write_private
from tools.recovery_capture_fixture import acquire_as_producer, source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_deletion_fixture import owner_content_call
from tools.recovery_floor_fixture import reconfigure_as_operator, retention_operator_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import (
    prepaid_removals,
    read_record_page,
    read_restore_prefix,
)
from tools.recovery_revocation_fixture import revocation_producers
from tools.recovery_task_fixture import seed_accepted_task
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


def test_operator_fence_keeps_independent_baseline_after_source_loss(tmp_path: Path) -> None:
    """Fence the source during custody outage and retain its unresolved generation."""
    from mycelial.services.recovery_baseline import capture_fenced_baseline, read_fenced_baseline
    from mycelial.services.recovery_epoch_operator import settle_open_intents
    from tools.recovery_baseline_fixture import (
        fetch_baseline_as,
        install_captured_baseline,
        link_client_profiles,
        open_linked_epoch,
        read_verified_evidence,
    )

    journal = RecoveryJournalFixture.start()
    source = None
    try:
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, _ = source.provision(
            "fencing_baseline",
            owner=uuid4().int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        password = source.directory / "baseline-exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "baseline_exporter", "password_file": str(password)}
        )
        operator = source.operator_settings()
        provision_backup_exporter(operator.model_copy(update={"name": exporter.name}), exporter)
        with source_profile(journal, settings) as volume:
            held = acquire_as_producer(journal, volume, interrupt_before_terminal=True)
        assert held.get("interruptedBeforeTerminal") is True, held
        checkpoint = JournalCheckpoint.model_validate(
            journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        )
        assert checkpoint.unresolvedCount == 1
        journal.stop_custodian()

        directory = tmp_path / "baseline"
        directory.mkdir(mode=0o700)
        runtime_pool = create_pool(settings.database, 1, control=False)
        try:
            with runtime_pool.connect() as writer:
                assert writer.execute(text("SELECT 1")).scalar_one() == 1
                writer.rollback()
                captured = capture_fenced_baseline(
                    operator=operator,
                    exporter=exporter,
                    authority=AuthorityRef(kind="agent", id=settings.instance_id),
                    checkpoint=checkpoint,
                    directory=directory,
                    enrollment_id=uuid4(),
                )
                with pytest.raises(DBAPIError):
                    writer.execute(text("SELECT 1"))
            runtime_pool.dispose()
            with pytest.raises(DBAPIError), runtime_pool.connect():
                pytest.fail("Source accepted a new connection after the operator fence")
        finally:
            runtime_pool.dispose()

        baseline = read_fenced_baseline(captured.path)
        assert baseline.manifest.headHash == checkpoint.headHash
        assert baseline.manifest.fence.connectionsAllowed is False
        assert baseline.manifest.fence.otherConnections == 0
        assert baseline.manifest.fence.preparedTransactions == 0
        records = list(baseline.iter_records())
        (coordinator,) = (row for family, row in records if family == "coordinator")
        assert coordinator["holder"] == held["holder"]
        assert coordinator["generation"] == held["generation"]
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
        pinned = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert pinned["baselineHash"] == captured.file_sha256
        assert pinned["headHash"] == checkpoint.headHash
        # The generation committed and its relay is not published. It is no abort, and
        # the check leaves the source fenced.
        with pytest.raises(ServiceFault, match="epoch_relay_pending"):
            settle_open_intents(
                operator, settings.database.name, captured, read_verified_evidence(journal)
            )
        runtime_pool = create_pool(settings.database, 1, control=False)
        with pytest.raises(DBAPIError), runtime_pool.connect():
            pytest.fail("The settlement opened the fenced source")
        runtime_pool.dispose()

        source.destroy_database_volume()
        captured.path.unlink()
        journal.restart_custodian()
        fetched = fetch_baseline_as(journal)
        assert fetched.get("fileSha256") == captured.file_sha256, fetched
        assert fetched["baselineHash"] == captured.file_sha256
        assert fetched["instances"] == [row for family, row in records if family == "instance"]
        assert fetched["coverageScopes"] == [] and fetched["unresolvedCount"] == 1
        pending = journal.sdk("transaction", role="reader", transactionId=held["transactionId"])
        assert pending["state"] == "pending" and pending["terminalReceipt"] is None

        # The same baseline opens the next epoch. Its history, the spent identity
        # and the unresolved generation stay visible to the installed clients.
        latest = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        open_linked_epoch(journal, captured, latest["checkpointRevision"])
        journal.restart_custodian()
        challenge = secrets.token_hex(32)
        stale = journal.sdk("checkpoint", role="reader", challenge=challenge)
        assert stale == {"error": "journal_epoch_mismatch"}
        link_client_profiles(journal, captured)
        linked = journal.sdk("checkpoint", role="reader", challenge=challenge)
        assert linked["epoch"] == 2 and linked["unresolvedCount"] == 1
        assert linked["headSequence"] == checkpoint.headSequence + 2
        assert linked["checkpointRevision"] > checkpoint.checkpointRevision
        assert linked["coverageScopes"] == [] and linked["stateRoot"] is None
        assert fetch_baseline_as(journal)["fileSha256"] == captured.file_sha256
        carried = journal.sdk("transaction", role="producer", transactionId=held["transactionId"])
        assert carried == pending
        terminal = journal.sdk(
            "commit",
            receipt=pending["intentReceipt"],
            capsule={
                "kind": "coordinator_fenced",
                "intentHash": pending["intentReceipt"]["recordHash"],
                "beforeGeneration": held["generation"] - 1,
                "afterGeneration": held["generation"],
                "holderId": held["holder"],
            },
        )
        assert terminal["epoch"] == 2 and terminal["phase"] == "commit", terminal
        journal.restart_custodian()
        evidence = read_restore_prefix(journal)
        assert evidence["checkpoint"]["unresolvedCount"] == 0, evidence
        assert [item["record"]["phase"] for item in evidence["records"]][-3:] == [
            "epoch_seal",
            "epoch_open",
            "commit",
        ]
    finally:
        if source is not None:
            source.close()
        journal.close()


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
        floor_volume, _ = clients.enter_context(
            retention_operator_profile(journal, settings, migrator)
        )
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            if registration["serviceId"] == journal.producer_service_id:
                registration["scopes"] = ["deletion", "fencing"]
            elif registration["role"] == "reader":
                registration["scopes"] = ["deletion", "fencing", "revocation"]
        journal.replace_registry(registry)
        owner_pool = create_pool(migrator, 1, control=False)
        try:
            with owner_pool.begin() as connection:
                # Configure the existing trusted owner-SDK compatibility seam.
                # This does not claim OIDC verification or restored authority.
                connection.execute(
                    text(
                        "UPDATE control.principals SET principal_id=:principal,"
                        "scopes=array_append(array_append(scopes,'owner:artifact:manage'),"
                        "'owner:policy:manage') WHERE principal_id=:previous"
                    ),
                    {"principal": UUID(HUMAN_SUBJECT), "previous": UUID(int=301)},
                )
                connection.execute(
                    text(
                        "UPDATE control.principals SET principal_id=:principal,"
                        "scopes=array_append(scopes,'owner:artifact:manage') "
                        "WHERE principal_id=:previous"
                    ),
                    {"principal": UUID(AUTOMATION_SUBJECT), "previous": UUID(int=304)},
                )
        finally:
            owner_pool.dispose()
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
        content = uuid4()
        private_value = "retention-replay-private-" + uuid4().hex
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(
            ownerId=settings.owner_id, agentId=settings.instance_id, name="recovery-retention"
        )
        with source_profile(journal, settings) as volume:
            assert "error" not in collection_call(
                journal,
                volume,
                {"operation": "setup", "principalId": HUMAN_SUBJECT, "policy": policy},
            )
            original_content = collection_call(
                journal,
                volume,
                {
                    "operation": "register",
                    "principalId": HUMAN_SUBJECT,
                    "contentId": str(content),
                    "privateValue": private_value,
                    "classification": "internal",
                    "contentClass": "input",
                    "allowControl": True,
                    "deleteBy": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                },
            )
            assert original_content.get("readable") is True, original_content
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
        # The policy body and its two command results each hold a prepaid removal.
        prepaid = prepaid_removals(journal)
        assert len(prepaid) == 3
        assert checkpoint.unresolvedCount == 3 + len(prepaid)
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
        assert private_value not in json.dumps(records)
        original_ledger = [row for family, row in records if family == "retained_contents"]
        original_storage = [row for family, row in records if family == "storage_usage"]
        assert len(original_ledger) == 1 and original_storage[0]["payload_bytes"] > 0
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
        shortened = reconfigure_as_operator(
            journal, floor_volume, operation_id=str(uuid4()), input_seconds=1
        )
        assert shortened.get("publicationState") == "published", shortened
        expected_expiry = datetime.fromisoformat(
            original_content["retention"]["collectedAt"]
        ) + timedelta(seconds=1)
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
                registration["scopes"] = ["deletion", "fencing", "revocation"]
        journal.replace_registry(registry)
        effective_ledger = before_revocation["projectedRetention"]["items"]
        assert len(effective_ledger) == 1
        assert datetime.fromisoformat(effective_ledger[0]["delete_by"]) == expected_expiry
        assert effective_ledger[0]["collected_at"] == original_ledger[0]["collected_at"]
        assert effective_ledger[0]["metadata_sha256"] == original_ledger[0]["metadata_sha256"]
        assert before_revocation["projectedRemovals"]["items"] == []
        assert before_revocation["application"]["payloadsUnavailable"] is True
        assert before_revocation["projectedStorage"]["items"] == original_storage
        increased = reconfigure_as_operator(
            journal,
            floor_volume,
            operation_id=str(uuid4()),
            input_seconds=settings.input_retention_seconds,
        )
        assert increased.get("publicationState") == "published", increased
        newer, derived, uncertain = uuid4(), uuid4(), uuid4()
        new_values = {
            newer: "new-original-private-" + uuid4().hex,
            derived: "new-derived-private-" + uuid4().hex,
            uncertain: "uncertain-private-" + uuid4().hex,
        }
        created = {}
        with source_profile(journal, settings) as volume:
            for identifier, operation in ((newer, "register"), (derived, "register_derived")):
                created[identifier] = collection_call(
                    journal,
                    volume,
                    {
                        "operation": operation,
                        "principalId": AUTOMATION_SUBJECT,
                        "contentId": str(identifier),
                        "privateValue": new_values[identifier],
                        "classification": "internal",
                        "contentClass": "input",
                        "allowControl": True,
                        "deleteBy": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                        "sources": [str(newer)] if identifier == derived else [],
                        "describeControl": True,
                    },
                )
                assert created[identifier].get("readable") is True, created[identifier]
            # A committed task derivation after the baseline binds only an
            # observed, uncaptured task parent. Restore must not rebuild it.
            task_pool = create_pool(migrator, 1, control=False)
            try:
                task, _ = seed_accepted_task(
                    task_pool,
                    settings.instance_id,
                    collected_at=datetime.now(UTC) - timedelta(minutes=1),
                    input_delete_by=datetime.now(UTC) + timedelta(hours=1),
                    provenance_delete_by=datetime.now(UTC) + timedelta(hours=1),
                )
            finally:
                task_pool.dispose()
            task_derived = uuid4()
            new_values[task_derived] = "task-derived-private-" + uuid4().hex
            task_created = collection_call(
                journal,
                volume,
                {
                    "operation": "register_task_derivation",
                    "principalId": AUTOMATION_SUBJECT,
                    "taskId": str(task),
                    "contentId": str(task_derived),
                    "privateValue": new_values[task_derived],
                    "classification": "internal",
                    "contentClass": "result",
                    "allowControl": False,
                    "deleteBy": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                    "sources": [],
                },
            )
            assert task_created.get("readable") is True, task_created
            interrupted_collection = collection_call(
                journal,
                volume,
                {
                    "operation": "register",
                    "principalId": AUTOMATION_SUBJECT,
                    "contentId": str(uncertain),
                    "privateValue": new_values[uncertain],
                    "classification": "internal",
                    "contentClass": "input",
                    "allowControl": True,
                    "deleteBy": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                    "interruptBeforeTerminal": True,
                },
            )
            assert interrupted_collection == {"interruptedBeforeTerminal": True}
        with source_profile(journal, settings) as volume:
            request = {"principalId": HUMAN_SUBJECT, "contentId": str(content)}
            owner_content_call(journal, volume, {**request, "operation": "poll"})
            assert owner_content_call(journal, volume, {**request, "operation": "publish"}) == {
                "pending": False
            }
        observed = [
            item["record"]["data"]
            for item in read_record_page(journal, after_sequence=0, limit=64)["records"]
            if item["record"]["phase"] == "commit"
            and item["record"]["data"]["kind"] == "content_local_removed"
        ]
        assert len(observed) == 1
        assert revocations.revoke(source.issuer, "issuer", source.issuer, "compromised") == {
            "revoked": True
        }
        assert revocations.revoke(source.issuer, "issuer", source.issuer, "compromised") == {
            "revoked": True
        }
        latest = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert latest["headSequence"] > enrolled["headSequence"]
        latest_prepaid = prepaid_removals(journal)
        assert prepaid <= latest_prepaid
        latest_unresolved = 2 + len(latest_prepaid)
        assert latest["unresolvedCount"] == latest_unresolved
        source.destroy_database_volume()
        journal.restart_custodian()
        after_loss = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert after_loss["baselineHash"] == captured.file_sha256
        assert after_loss["headHash"] == latest["headHash"]
        assert after_loss["unresolvedCount"] == latest_unresolved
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
        assert fetched["coverageScopes"] == []
        assert fetched["unresolvedCount"] == latest_unresolved
        joined = fetch_baseline_as(journal, replay=True)
        assert joined.get("baselineHash") == captured.file_sha256, joined
        assert joined["acceptedHeadHash"] == latest["headHash"]
        pending = joined["pendingNow"]
        assert isinstance(pending, list) and latest_prepaid <= set(pending)
        pending = [item for item in pending if item not in latest_prepaid]
        assert len(pending) == 2
        at_baseline = joined["pendingAtBaseline"]
        assert isinstance(at_baseline, list) and prepaid <= set(at_baseline)
        at_baseline = [item for item in at_baseline if item not in prepaid]
        assert len(at_baseline) == 3
        assert straddled["transactionId"] in at_baseline
        assert straddled["transactionId"] not in pending
        assert straddled_revocation["transactionId"] in at_baseline
        assert straddled_revocation["transactionId"] not in pending
        assert len(set(pending) & set(at_baseline)) == 1
        suffix = joined["suffix"]
        assert isinstance(suffix, list)
        collection_plans = {
            item["record"]["data"]["collectionPlan"]["contentId"]: item["record"]
            for item in suffix
            if item["record"]["phase"] == "intent"
            and item["record"]["data"].get("kind")
            in {"original_collection_planned", "derived_collection_planned"}
        }
        task_plans = [
            item["record"]
            for item in suffix
            if item["record"]["phase"] == "intent"
            and item["record"]["data"].get("kind") == "task_derivation_planned"
        ]
        assert [plan["data"]["collectionPlan"]["contentId"] for plan in task_plans] == [
            str(task_derived)
        ]
        assert task_plans[0]["transactionId"] not in pending
        pending_plan = collection_plans[str(uncertain)]
        assert pending_plan["transactionId"] in pending
        assert pending_plan["transactionId"] not in at_baseline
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
                for name in (
                    "projectedRetention",
                    "projectedOrigins",
                    "projectedRemovals",
                    "projectedStorage",
                ):
                    assert after_failure[name] == before_revocation[name]
            projected = client.snapshot(
                stale_cursor=before_revocation["principalsPages"][0]["nextCursor"]
            )
            assert "error" not in projected, projected
            report = projected["application"]
            assert report["projectionRoot"] != before_revocation["application"]["projectionRoot"]
            assert report["matchesAcceptedJournalHead"] is True
            assert report["baselineHash"] == captured.file_sha256
            assert report["acceptedHeadHash"] == latest["headHash"]
            assert report["unresolvedCount"] == latest_unresolved
            assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
            assert report["missingEvidenceScopes"]
            # Exactly the uncaptured task derivation's obligation: restore did not
            # rebuild that row, so it reports the transition as deferred.
            assert report["deferredTransitions"] == 1
            assert report["projectedRecords"] == captured.manifest.rows + 6
            ledgers = {row["content_id"]: row for row in projected["projectedRetention"]["items"]}
            origins = {row["artifact_id"]: row for row in projected["projectedOrigins"]["items"]}
            assert set(ledgers) == set(origins) == {str(content), str(newer), str(derived)}
            assert str(task_derived) not in ledgers, "uncaptured task parent was reconstructed"
            assert ledgers[str(content)] == before_revocation["projectedRetention"]["items"][0]
            for identifier in (newer, derived):
                row, origin = ledgers[str(identifier)], origins[str(identifier)]
                actual, plan = (
                    created[identifier],
                    collection_plans[str(identifier)]["data"]["collectionPlan"],
                )
                assert row["metadata_sha256"] == origin["metadata_sha256"] == plan["metadataSha256"]
                assert origin["content_sha256"] == actual["originRef"]["sha256"]
                assert origin["revision"] == actual["control"]["revision"]
                assert origin["control_retention_allowed"] == actual["control"]["allowed"]
                assert datetime.fromisoformat(row["collected_at"]) == datetime.fromisoformat(
                    actual["retention"]["collectedAt"]
                )
                assert datetime.fromisoformat(row["delete_by"]) == datetime.fromisoformat(
                    actual["retention"]["deleteBy"]
                )
                assert datetime.fromisoformat(row["delete_by"]) - datetime.fromisoformat(
                    row["collected_at"]
                ) > timedelta(minutes=30)
            assert ledgers[str(newer)]["source_ids"] == []
            assert ledgers[str(derived)]["source_ids"] == [str(newer)]
            assert all(value not in json.dumps(projected) for value in new_values.values())
            assert projected["rawRetention"]["items"] == []
            removals = projected["projectedRemovals"]["items"]
            assert len(removals) == 1
            assert removals[0]["kind"] == "registered_content"
            assert removals[0]["record_key"] == str(content)
            assert datetime.fromisoformat(removals[0]["delete_by"]) == expected_expiry
            assert datetime.fromisoformat(removals[0]["removed_at"]) == datetime.fromisoformat(
                observed[0]["removedAt"]
            )
            assert (
                removals[0]["payload_bytes_reclaimed"] == observed[0]["payloadBytesReclaimed"] > 0
            )
            assert projected["projectedStorage"]["items"] == original_storage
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
            assert offline["projectedRetention"] == repeated["projectedRetention"]
            assert offline["projectedOrigins"] == repeated["projectedOrigins"]
            assert offline["projectedRemovals"] == repeated["projectedRemovals"]
            assert offline["projectedStorage"] == repeated["projectedStorage"]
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
