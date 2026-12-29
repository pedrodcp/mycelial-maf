"""Reconstruct network membership history without reviving membership authority."""

from __future__ import annotations

import json
import os
import platform
import secrets
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import text

from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.operator import configure_retention
from mycelial.services.recovery_baseline import capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from mycelial.services.restore_reconciliation import reconcile_configuration_copies
from tools.identity_fixture import write_private
from tools.network_fixture import ADMIN_ID, NETWORK_ID
from tools.recovery_baseline_fixture import install_captured_baseline
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import prepaid_removals, read_restore_prefix
from tools.recovery_membership_fixture import RecoveryNetworkDatabase, membership_call
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import overlay_client
from tools.restore_snapshot_fixture import (
    create_snapshot_archive,
    fail_projection_commit,
    restore_snapshot_target,
)

pytestmark = [
    pytest.mark.acceptance("A08", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_MEMBERSHIP_REPLAY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real network SDK, fenced baseline, TLS PostgreSQL and separate custody",
    ),
]


def _safe(record: dict[str, Any]) -> dict[str, Any]:
    """Compare public control metadata without retaining the private change reason."""
    return {key: value for key, value in record.items() if key != "reasonCode"}


def test_membership_replay_preserves_revisions_and_uncertain_later_removal(tmp_path: Path) -> None:
    # Every retained private value keeps one removal open, and each open record
    # reserves about 1.1 MB for its end.
    journal = RecoveryJournalFixture.start(
        authority_id=NETWORK_ID, authority_kind="network", total_bytes=67_108_864
    )
    source = target = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["deletion", "fencing", "revocation"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RecoveryNetworkDatabase.start()
        assert isinstance(source, RecoveryNetworkDatabase)
        settings = source.provision_network()
        settings = settings.model_copy(update={"configuration_retention_seconds": 86400})
        # The genuine network exporter requires a distinct claim-only identity,
        # even for this empty configuration set. No token or remote grant is
        # fabricated: NetworkBackupSource performs the ordinary metadata checks.
        backup_principal = uuid4()
        operator = create_pool(
            source.operator_settings().model_copy(update={"name": settings.database.name}),
            1,
            control=False,
        )
        try:
            with operator.begin() as connection:
                configure_retention(connection, settings)
                connection.execute(
                    text(
                        "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                        "scopes,enabled,network_id) VALUES(:id,:issuer,'backup-replay',"
                        "'backup-replay','network_service',ARRAY['network:configuration:claim'],true,:network)"
                    ),
                    {
                        "id": backup_principal,
                        "issuer": source.issuer,
                        "network": settings.network_id,
                    },
                )
        finally:
            operator.dispose()
        assertion, proof, network_profile = (
            tmp_path / "backup-assertion.json",
            tmp_path / "backup-proof.json",
            tmp_path / "backup-profile.json",
        )
        write_private(
            assertion,
            json.dumps(
                RSAKey.generate_key(2048, parameters={"kid": "backup-replay-1"}).as_dict(
                    private=True
                )
            ),
        )
        write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
        write_private(
            network_profile,
            json.dumps(
                {
                    "version": 1,
                    "networkId": NETWORK_ID,
                    "principalId": str(backup_principal),
                    "issuer": source.issuer,
                    "clientId": "backup-replay",
                    "tokenEndpoint": f"{source.issuer}/protocol/openid-connect/token",
                    "assertionKeyFile": str(assertion),
                    "proofKeyFile": str(proof),
                    "caFile": str(source.directory / "tls.crt"),
                }
            ),
        )
        members = (source.agent_id, source.second_agent_id)
        approved = {}
        with source_profile(journal, settings) as volume:
            for agent, principal in zip(
                members, (source.agent_principal_id, source.second_principal_id), strict=True
            ):
                requested = membership_call(
                    journal,
                    volume,
                    {
                        "operation": "enroll",
                        "principalId": principal,
                        "omitProfile": True,
                        "body": {
                            "commandId": str(uuid4()),
                            "networkId": NETWORK_ID,
                            "agentId": agent,
                            "principalId": principal,
                            "apiBaseUri": "https://localhost:9444/",
                        },
                    },
                )
                assert requested.get("state") == "requested", requested
                approved[agent] = membership_call(
                    journal,
                    volume,
                    {
                        "operation": "manage",
                        "principalId": ADMIN_ID,
                        "omitProfile": True,
                        "body": {
                            "commandId": str(uuid4()),
                            "agentId": agent,
                            "expectedRevision": requested["revision"],
                            "state": "approved",
                            "reasonCode": "initial_review",
                        },
                    },
                )
                assert approved[agent].get("state") == "approved", approved[agent]

        password = source.directory / "replay-exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "membership_exporter", "password_file": str(password)}
        )
        provision_backup_exporter(
            source.operator_settings().model_copy(update={"name": settings.database.name}), exporter
        )
        archive = create_snapshot_archive(
            settings, exporter, tmp_path / "archive", network_profile=network_profile
        )
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        root = tmp_path / "target"
        restore = restore_snapshot_target(target, archive, root)
        private_reason = "private-membership-replay-" + uuid4().hex
        straddled = {
            "operation": "manage",
            "principalId": ADMIN_ID,
            "body": {
                "commandId": str(uuid4()),
                "agentId": members[0],
                "expectedRevision": approved[members[0]]["revision"],
                "state": "suspended",
                "reasonCode": private_reason,
            },
        }
        with source_profile(journal, settings) as volume:
            assert membership_call(
                journal, volume, {**straddled, "interruptBeforeTerminal": True}
            ) == {"interruptedBeforeTerminal": True}
        checkpoint = JournalCheckpoint.model_validate(
            journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        )
        # Each retained private value also holds one prepaid removal.
        prepaid = prepaid_removals(journal)
        assert prepaid and checkpoint.unresolvedCount == 1 + len(prepaid)
        journal.stop_custodian()
        directory = tmp_path / "baseline"
        directory.mkdir(mode=0o700)
        captured = capture_fenced_baseline(
            operator=source.operator_settings(),
            exporter=exporter,
            authority=AuthorityRef(kind="network", id=NETWORK_ID),
            checkpoint=checkpoint,
            directory=directory,
            enrollment_id=uuid4(),
        )
        install_captured_baseline(journal, captured)
        # Enable independently authenticated disclosure only, never source or
        # restored work. The current baseline download requires all eight scopes.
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
        operator = create_pool(source.operator_settings(), 1, control=False)
        try:
            with operator.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
                database = connection.dialect.identifier_preparer.quote(settings.database.name)
                connection.exec_driver_sql(  # noqa: S608 -- provisioned, independently quoted name.
                    f"ALTER DATABASE {database} ALLOW_CONNECTIONS true"
                )
        finally:
            operator.dispose()
        with source_profile(journal, settings) as volume:
            suspended_first = membership_call(journal, volume, straddled)
        assert suspended_first.get("state") == "suspended", suspended_first
        with overlay_client(journal, restore, root) as client:
            before = client.snapshot()
            assert "error" not in before, before
            assert before["projectionStatus"]["deferredTransitions"] == 0
            rows = {row["agent_id"]: row for row in before["projectedMemberships"]["items"]}
            assert rows[members[0]]["record"] == _safe(suspended_first)
            assert rows[members[0]]["revision"] == suspended_first["revision"]
            with source_profile(journal, settings) as volume:
                reapproved = membership_call(
                    journal,
                    volume,
                    {
                        "operation": "manage",
                        "principalId": ADMIN_ID,
                        "body": {
                            "commandId": str(uuid4()),
                            "agentId": members[0],
                            "expectedRevision": suspended_first["revision"],
                            "state": "approved",
                            "reasonCode": private_reason,
                        },
                    },
                )
                suspended_second = membership_call(
                    journal,
                    volume,
                    {
                        "operation": "manage",
                        "principalId": ADMIN_ID,
                        "body": {
                            "commandId": str(uuid4()),
                            "agentId": members[1],
                            "expectedRevision": approved[members[1]]["revision"],
                            "state": "suspended",
                            "reasonCode": private_reason,
                        },
                    },
                )
                assert reapproved.get("state") == "approved", reapproved
                assert suspended_second.get("state") == "suspended", suspended_second
                assert membership_call(
                    journal,
                    volume,
                    {
                        "operation": "manage",
                        "principalId": ADMIN_ID,
                        "interruptBeforeTerminal": True,
                        "body": {
                            "commandId": str(uuid4()),
                            "agentId": members[1],
                            "expectedRevision": suspended_second["revision"],
                            "state": "removed",
                            "reasonCode": private_reason,
                        },
                    },
                ) == {"interruptedBeforeTerminal": True}
            source.destroy_database_volume()
            captured.path.unlink()
            journal.restart_custodian()
            with fail_projection_commit(restore):
                assert client.snapshot().get("error") == "restore_projection_unavailable"
                with overlay_client(journal, restore, root, reader_only=True) as reader:
                    persisted = reader.inspect_snapshot()
                assert persisted["projectedMemberships"] == before["projectedMemberships"]
            projected = client.snapshot()
            assert "error" not in projected, projected
            report = projected["projectionStatus"]
            # Private values retained after the baseline have no restored body, so
            # their first bounds stay deferred: three for each of three commands.
            bounds = sum(
                entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "first_retention_bound"
                and entry["record"]["sequence"] > report["baselineHeadSequence"]
                for entry in read_restore_prefix(journal)["records"]
            )
            assert bounds == 9 and report["deferredTransitions"] == bounds
            assert report["unresolvedCount"] == 1 + len(prepaid_removals(journal))
            assert report["projectedRecords"] == captured.manifest.rows
            assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
            assert report["missingEvidenceScopes"]
            assert report["projectionRoot"] != before["projectionStatus"]["projectionRoot"]
            # This network holds no configuration copy, so there is nobody to ask.
            live = reconcile_configuration_copies(restore, {})
            assert live["projectionRoot"] == report["projectionRoot"]
            assert live["items"] == [] and live["ready"] is False
            rows = {row["agent_id"]: row for row in projected["projectedMemberships"]["items"]}
            for agent, actual in ((members[0], reapproved), (members[1], suspended_second)):
                assert rows[agent]["record"] == _safe(actual)
                assert rows[agent]["revision"] == actual["revision"]
                assert rows[agent]["state"] == actual["state"]
            archived = {row["agent_id"]: row for row in projected["rawMemberships"]["items"]}
            assert all(archived[agent]["record"] == _safe(approved[agent]) for agent in members)
            assert private_reason not in json.dumps(projected)
            assert (
                client.snapshot()["projectionStatus"]["projectionRoot"] == report["projectionRoot"]
            )
        journal.stop_custodian()
        with overlay_client(journal, restore, root, reader_only=True) as reader:
            assert (
                reader.inspect_snapshot()["projectedMemberships"]
                == projected["projectedMemberships"]
            )
    finally:
        if target is not None:
            target.close()
        if source is not None:
            source.close()
        journal.close()
