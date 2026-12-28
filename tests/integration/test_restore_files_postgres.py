"""Recover confirmed file controls after actual source DB and file-volume loss.

The established trusted owner SDK and protected operator compatibility seams use
real TLS PostgreSQL, source file I/O and independent signed custody. No IdP,
supervisor, live permission or payload restoration is claimed by this tracer.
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
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.recovery_baseline import capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from tools.identity_fixture import write_private
from tools.recovery_baseline_fixture import install_captured_baseline
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_file_collection_fixture import file_collection_call, file_collection_volume
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import prepaid_removals, read_restore_prefix
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import overlay_client
from tools.restore_snapshot_fixture import (
    create_snapshot_archive,
    fail_projection_commit,
    restore_snapshot_target,
)

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_FILE_REPLAY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed file SDK, actual source-volume loss, TLS PG and custody",
    ),
]


def test_confirmed_file_controls_survive_source_loss_without_restoring_bytes(
    tmp_path: Path,
) -> None:
    journal = RecoveryJournalFixture.start()
    source = target = operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, migrator = source.provision(
            "file_replay",
            owner=uuid4().int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        principal = UUID(int=301)
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET scopes=array_append("
                    "array_append(scopes,'owner:artifact:manage'),'owner:policy:manage') "
                    "WHERE principal_id=:id"
                ),
                {"id": principal},
            )
        password = source.directory / "file-replay-exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "file_replay_exporter", "password_file": str(password)}
        )
        provision_backup_exporter(
            source.operator_settings().model_copy(update={"name": settings.database.name}),
            exporter,
        )
        archive = create_snapshot_archive(settings, exporter, tmp_path / "archive")
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=settings.owner_id, agentId=settings.instance_id, name="file-replay")
        prior, newer, derived, uncertain = (uuid4() for _ in range(4))

        def request(identifier: UUID) -> dict[str, Any]:
            return {
                "principalId": str(principal),
                "contentId": str(identifier),
                "privateValue": "file-replay-private-" + identifier.hex,
                "repeat": 1024,
                "classification": "file-replay-class-" + identifier.hex,
                "contentClass": "input",
                "allowControl": True,
                "mediaType": "application/octet-stream",
                "context": {
                    "kind": "goal",
                    "goalRef": {"agentId": settings.instance_id, "goalId": str(uuid4())},
                },
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=30)).isoformat(),
            }

        old_request, new_request, pending_request = (
            request(identifier) for identifier in (prior, newer, uncertain)
        )
        with (
            source_profile(journal, settings) as volume,
            file_collection_volume(journal) as files,
        ):
            assert "error" not in collection_call(
                journal,
                volume,
                {"operation": "setup", "principalId": str(principal), "policy": policy},
            )
            assert file_collection_call(
                journal, volume, files, {**old_request, "interruptBeforeTerminal": True}
            ) == {"interruptedBeforeTerminal": True}
            checkpoint = JournalCheckpoint.model_validate(
                journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            )
            # The one uncertain file holds its collection and its staging intent. Each
            # retained policy record also holds one prepaid removal.
            prepaid = prepaid_removals(journal)
            assert prepaid and checkpoint.unresolvedCount == 2 + len(prepaid)
            journal.stop_custodian()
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
            baseline_files = [
                row for family, row in captured.iter_records() if family == "artifacts"
            ]
            assert len(baseline_files) == 1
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
            operator.dispose()
            operator = create_pool(source.operator_settings(), 1, control=False)
            with operator.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
                name = connection.dialect.identifier_preparer.quote(settings.database.name)
                connection.exec_driver_sql(  # noqa: S608 -- quoted provisioned identifier.
                    f"ALTER DATABASE {name} ALLOW_CONNECTIONS true"
                )
            old_file = file_collection_call(journal, volume, files, old_request)
            new_file = file_collection_call(journal, volume, files, new_request)
            assert old_file.get("readable") is True, old_file
            assert new_file.get("readable") is True, new_file
            child = collection_call(
                journal,
                volume,
                {
                    **new_request,
                    "operation": "register_derived",
                    "contentId": str(derived),
                    "sources": [str(newer)],
                    "privateValue": "file-descendant-private-" + derived.hex,
                    "describeControl": True,
                },
            )
            assert child.get("readable") is True, child
            assert file_collection_call(
                journal, volume, files, {**pending_request, "interruptBeforeTerminal": True}
            ) == {"interruptedBeforeTerminal": True}
        # The private file volume is actually removed above, independently of
        # the following verified destruction of the source PostgreSQL volume.
        prefix = read_restore_prefix(journal)
        assert "error" not in prefix, prefix
        prepaid = prepaid_removals(journal)
        assert prefix["checkpoint"]["unresolvedCount"] == 2 + len(prepaid)
        source.destroy_database_volume()
        captured.path.unlink()
        journal.restart_custodian()
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        root = tmp_path / "target"
        restore = restore_snapshot_target(target, archive, root)
        with overlay_client(journal, restore, root) as client:
            projected = client.snapshot()
            assert "error" not in projected, projected
            controls = {row["artifact_id"]: row for row in projected["projectedFiles"]["items"]}
            assert set(controls) == {str(prior), str(newer)}, "confirmed later file control missing"
            assert controls[str(prior)] == baseline_files[0]
            row = controls[str(newer)]
            manifest = new_file["manifest"]
            assert row == {
                "artifact_id": str(newer),
                "token": None,
                "size_bytes": new_file["sizeBytes"],
                "content_sha256": new_file["contentSha256"],
                "binding_sha256": next(
                    item["record"]["data"]["collectionPlan"]["artifactBindingSha256"]
                    for item in prefix["records"]
                    if item["record"]["data"].get("kind") == "file_collection_planned"
                    and item["record"]["data"]["collectionPlan"]["contentId"] == str(newer)
                ),
                "state": "available",
                "due_by": None,
                "delete_by": None,
                "reserved_bytes": new_file["sizeBytes"],
            }
            assert (
                hashlib.sha256((new_request["privateValue"] * 1024).encode()).hexdigest()
                == row["content_sha256"]
            )
            ledgers = {row["content_id"]: row for row in projected["projectedRetention"]["items"]}
            origins = {row["artifact_id"]: row for row in projected["projectedOrigins"]["items"]}
            assert set(ledgers) == set(origins) == {str(prior), str(newer), str(derived)}
            assert ledgers[str(derived)]["source_ids"] == [str(newer)]
            assert datetime.fromisoformat(
                ledgers[str(newer)]["collected_at"]
            ) == datetime.fromisoformat(manifest["createdAt"])
            assert datetime.fromisoformat(
                ledgers[str(newer)]["delete_by"]
            ) == datetime.fromisoformat(manifest["retention"]["deleteBy"])
            assert datetime.fromisoformat(
                ledgers[str(derived)]["delete_by"]
            ) <= datetime.fromisoformat(ledgers[str(newer)]["delete_by"])
            report = projected["projectionStatus"]
            # A finished staging step has no restored control row. It stays deferred.
            staged = sum(
                entry["record"]["phase"] == "commit"
                and entry["record"]["data"]["kind"] == "file_staging_finished"
                and entry["record"]["sequence"] > report["baselineHeadSequence"]
                for entry in prefix["records"]
            )
            assert staged == 2 and report["deferredTransitions"] == staged
            assert report["unresolvedCount"] == 2 + len(prepaid)
            assert report["projectedRecords"] == captured.manifest.rows + 5
            assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
            assert projected["application"]["payloadsUnavailable"] is True
            serialized = json.dumps(projected)
            assert all(
                value["privateValue"] not in serialized
                for value in (old_request, new_request, pending_request)
            )
            assert (
                client.snapshot()["projectionStatus"]["projectionRoot"] == report["projectionRoot"]
            )
            with fail_projection_commit(restore):
                assert client.snapshot().get("error") == "restore_projection_unavailable"
                with overlay_client(journal, restore, root, reader_only=True) as reader:
                    assert (
                        reader.inspect_snapshot()["projectedFiles"] == projected["projectedFiles"]
                    )
        journal.stop_custodian()
        with overlay_client(journal, restore, root, reader_only=True) as reader:
            assert reader.inspect_snapshot()["projectedFiles"] == projected["projectedFiles"]
            unresolved: list[dict[str, Any]] = []
            cursor = None
            while len(unresolved) < report["unresolvedCount"]:
                pending = reader.inspect_uncertainty(cursor=cursor)
                assert len(pending["items"]) == 1
                unresolved.append(pending["items"][0]["intent"]["record"]["data"])
                cursor = pending.get("nextCursor")
            assert cursor is None
            files_left = [item for item in unresolved if item["kind"] != "record_removal_planned"]
            assert {item["kind"] for item in files_left} == {
                "file_collection_planned",
                "file_staging_planned",
            }
            collection = next(
                item for item in files_left if item["kind"] == "file_collection_planned"
            )
            assert collection["inputs"]["contentId"] == str(uncertain)
    finally:
        if operator is not None:
            operator.dispose()
        if target is not None:
            target.close()
        if source is not None:
            source.close()
        journal.close()
