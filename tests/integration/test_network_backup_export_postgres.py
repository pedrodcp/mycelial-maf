"""Qualify network backup copy permission with the genuine separate OIDC identity."""

from __future__ import annotations

import base64
import inspect
import json
import os
import platform
import secrets
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy import text

from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.approvals import ApprovalStore
from mycelial.services.database import create_pool
from mycelial.services.operator import configure_retention, register_membership_receiver
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceFault
from tests.integration.test_configuration_backup_identity_postgres import (
    BackupOidcCase,
    backup_oidc_case,
    configuration_case,
)
from tests.integration.test_configuration_backup_identity_postgres import (
    environment as authority_environment,
)
from tests.integration.test_live_authority import Environment
from tools.identity_fixture import write_private
from tools.network_fixture import NETWORK_SERVICE_ID

__all__ = ["environment", "configuration_case", "backup_oidc_case"]
pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_NETWORK_BACKUP_EXPORT_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed network exporter and real separate source-backup OIDC identity",
    ),
]


@pytest.fixture(scope="module")
def environment(request: pytest.FixtureRequest) -> Iterator[Environment]:
    """Isolate destructive source expiry using the unchanged real authority harness."""
    assert request.param in {
        "shared",
        "owner_expiry",
        "owner_expiry_unconfigured",
        "owner_expiry_unsynchronised",
        "receiver_expiry_unconfigured",
        "receiver_expiry_unsynchronised",
    }
    factory = cast(
        Callable[[pytest.FixtureRequest], Iterator[Environment]],
        inspect.unwrap(authority_environment),
    )
    yield from factory(request)


def _require_backup_approval(backup: BackupOidcCase) -> None:
    """Activate a real owner policy for this separate authenticated recipient."""
    case, e = backup.configuration, backup.configuration.environment
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(
        name="resumable-backup-" + uuid4().hex,
        ownerId=e.agent_settings.owner_id,
        agentId=e.agent_settings.instance_id,
    )
    body["rules"] = [
        {
            "ruleId": "approve-exact-archive-copy",
            "operations": ["configuration.backup"],
            "when": {
                "fact": "/recipient/principalId",
                "op": "eq",
                "valueType": "string",
                "value": str(backup.principal_id),
            },
            "effect": "require_approval",
            "reasonCode": "owner_policy",
        }
    ]
    policies = PolicyStore(e.authority.store)
    policies.register(
        case.owner, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body})
    )
    with e.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one()
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:approval:manage') WHERE principal_id=:owner"
            ),
            {"owner": case.owner.principal_id},
        )
    policies.change(
        case.owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "expectedRevision": revision,
                "kind": "policy",
                "definitionRef": definition_reference(body),
                "command": "activate",
            }
        ),
    )


@pytest.mark.parametrize(
    ("scenario", "environment"),
    [
        ("snapshot_sdk", "shared"),
        ("scheduled_job", "shared"),
        ("approval_resume", "shared"),
        ("owner_expiry", "owner_expiry"),
        ("owner_expiry_unconfigured", "owner_expiry_unconfigured"),
        ("owner_expiry_unsynchronised", "owner_expiry_unsynchronised"),
        ("receiver_expiry_unconfigured", "receiver_expiry_unconfigured"),
        ("receiver_expiry_unsynchronised", "receiver_expiry_unsynchronised"),
    ],
    indirect=["environment"],
    ids=[
        "snapshot_sdk",
        "scheduled_job",
        "approval_resume",
        "owner_expiry",
        "owner_expiry_unconfigured",
        "owner_expiry_unsynchronised",
        "receiver_expiry_unconfigured",
        "receiver_expiry_unsynchronised",
    ],
)
def test_network_export_obtains_fresh_backup_claim_before_copying_known_capability(
    backup_oidc_case: BackupOidcCase,
    tmp_path: Path,
    scenario: str,
) -> None:
    """Publication provenance cannot replace a fresh source-owner backup decision."""
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.backup_jobs import BackupJobSettings, backup_job_status, run_backup_job
    from mycelial.services.backup_settings import BackupSettings
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.network_backup_source import NetworkBackupSource

    backup = backup_oidc_case
    case, e = backup.configuration, backup.configuration.environment
    provider = UUID(e.agent_settings.instance_id)
    reference = case.request["configurationRef"]
    registration = PolicyStore(e.authority.store).read(case.owner, reference)
    body = registration["body"]
    encoded = rfc8785.dumps(body)
    with e.operator.begin() as connection:
        original = dict(
            connection.execute(
                text(
                    "SELECT r.body_id,r.collected_at,r.original_delete_by FROM "
                    "control.configuration_retention r JOIN control.definitions d USING(body_id) "
                    "WHERE d.name=:name AND d.version=:version AND d.sha256=:sha256"
                ),
                reference,
            )
            .mappings()
            .one()
        )
        identity = dict(
            connection.execute(
                text(
                    "SELECT issuer,subject,client_id FROM control.principals WHERE principal_id=:id"
                ),
                {"id": backup.principal_id},
            )
            .mappings()
            .one()
        )
        claims_before = connection.execute(
            text(
                "SELECT count(*) FROM control.configuration_claims WHERE "
                "recipient_principal_id=:recipient AND body_id=:body "
                "AND record->>'operation'='configuration.backup'"
            ),
            {"recipient": backup.principal_id, "body": original["body_id"]},
        ).scalar_one()
    operator_settings = e.fixture.operator_settings().model_copy(
        update={"name": e.network_settings.database.name}
    )
    operator = create_pool(operator_settings, 1, control=False)
    configured = e.network_settings.model_copy(update={"configuration_retention_seconds": 600})
    copy_id = uuid4()
    try:
        with operator.begin() as connection:
            configure_retention(connection, configured)
            connection.execute(
                text(
                    "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                    "scopes,enabled,network_id) VALUES(:id,:issuer,:subject,:client_id,"
                    "'network_service',ARRAY['network:configuration:claim'],true,:network)"
                ),
                {**identity, "id": backup.principal_id, "network": UUID(configured.network_id)},
            )
            values = {**reference, "agent": provider, "size": len(encoded)}
            # This is a known already-retained copy, not legacy repair. Actual
            # publication consent/receipt is independently qualified through the
            # network API; this tracer isolates the distinct backup decision.
            connection.execute(
                text(
                    "INSERT INTO control.capabilities(agent_id,name,version,sha256,logical_bytes) "
                    "VALUES(:agent,:name,:version,:sha256,:size)"
                ),
                values,
            )
            connection.execute(
                text(
                    "INSERT INTO payload.capability_bodies(agent_id,name,version,sha256,"
                    "body,logical_bytes) VALUES(:agent,:name,:version,:sha256,"
                    "CAST(:body AS jsonb),:size)"
                ),
                {**values, "body": encoded.decode()},
            )
            now = datetime.now(UTC)
            until = min(now + timedelta(seconds=600), original["original_delete_by"])
            connection.execute(
                text(
                    "INSERT INTO control.network_configuration_retention(body_id,agent_id,name,"
                    "version,sha256,source_owner_id,recipient_principal_id,publisher_principal_id,"
                    "source_collected_at,source_original_delete_by,collected_at,original_delete_by,"
                    "effective_delete_by) VALUES(:copy,:agent,:name,:version,:sha256,:owner,"
                    ":recipient,:publisher,:first,:source_until,:now,:until,:until)"
                ),
                {
                    **values,
                    "copy": copy_id,
                    "owner": UUID(e.agent_settings.owner_id),
                    "recipient": UUID(NETWORK_SERVICE_ID),
                    "publisher": UUID(e.fixture.agent_principal_id),
                    "first": original["collected_at"],
                    "source_until": original["original_delete_by"],
                    "now": now,
                    "until": until,
                },
            )
            connection.execute(
                text(
                    "UPDATE control.storage_usage SET control_bytes=control_bytes+8192,"
                    "payload_bytes=payload_bytes+:size WHERE singleton"
                ),
                {"size": len(encoded)},
            )
            connection.execute(
                text(
                    "INSERT INTO control.publication_usage(principal_id,control_bytes,"
                    "payload_bytes) "
                    "VALUES(:publisher,4096,:size) ON CONFLICT(principal_id) DO UPDATE SET "
                    "control_bytes=control.publication_usage.control_bytes+4096,"
                    "payload_bytes=control.publication_usage.payload_bytes+excluded.payload_bytes"
                ),
                {"publisher": UUID(e.fixture.agent_principal_id), "size": len(encoded)},
            )
            stored = dict(
                connection.execute(
                    text(
                        "SELECT collected_at,original_delete_by,effective_delete_by FROM "
                        "control.network_configuration_retention WHERE body_id=:copy"
                    ),
                    {"copy": copy_id},
                )
                .mappings()
                .one()
            )
        with operator.begin() as connection:
            pinned_origin = connection.execute(
                text("SELECT control_origin FROM control.membership_receivers WHERE agent_id=:id"),
                {"id": provider},
            ).scalar_one_or_none()
        if pinned_origin is None:
            register_membership_receiver(operator, provider, backup.settings.control_origin)
        else:
            assert pinned_origin == backup.settings.control_origin
        password = tmp_path / "exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = configured.database.model_copy(
            update={"role": "network_backup_" + uuid4().hex[:20], "password_file": str(password)}
        )
        provision_backup_exporter(operator_settings, exporter)
        lock_file = tmp_path / "uv.lock"
        lock_file.write_bytes(Path("uv.lock").read_bytes())
        lock_file.chmod(0o600)
        with pytest.raises(ServiceFault, match="backup_network_configuration_unavailable"):
            with StreamingSnapshot(exporter, configuration_seconds=600, lock_file=lock_file):
                pytest.fail("network copy exported without a source-backup authority")
        directory = tmp_path / "encrypted-backups"
        directory.mkdir(mode=0o700)
        signer = Ed25519PrivateKey.generate()
        signing_key = tmp_path / "owner-backup-signing.key"
        write_private(signing_key, base64.b64encode(signer.private_bytes_raw()).decode())
        registry = tmp_path / "trusted-backup-signers.json"
        write_private(
            registry,
            json.dumps(
                {
                    "version": 1,
                    "signers": [
                        {
                            "keyId": "network-owner-test",
                            "authorityRef": {"kind": "network", "id": configured.network_id},
                            "publicKey": base64.b64encode(
                                signer.public_key().public_bytes_raw()
                            ).decode(),
                        }
                    ],
                }
            ),
        )
        age = Path(os.environ["MYCELIAL_AGE_BINARY"])
        identity_file = tmp_path / "owner-age-identity.txt"
        keygen = age.with_name("age-keygen")
        subprocess.run(
            [str(keygen), "-o", str(identity_file)], capture_output=True, check=True, timeout=15
        )
        recipient = subprocess.run(
            [str(keygen), "-y", str(identity_file)],
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        ).stdout.strip()
        settings = BackupSettings(
            version=1,
            directory=str(directory),
            authority_kind="network",
            authority_id=configured.network_id,
            trusted_signers_file=str(registry),
            configuration_database=exporter,
            configuration_retention_seconds=600,
            network_backup_profile=str(backup.profile_file),
        )
        approval_ids: list[UUID] = []
        pending_backup_id: str | None = None
        job_profile = tmp_path / "network-backup-job.toml"
        cli = [sys.executable, "-m", "mycelial", "backup"]
        if scenario != "snapshot_sdk":
            job = BackupJobSettings(
                version=1,
                backup=settings,
                age_binary=str(age),
                recipients=[recipient],
                signing_key_file=str(signing_key),
                signing_key_id="network-owner-test",
                lock_file=str(lock_file),
            )
            if scenario == "approval_resume":
                _require_backup_approval(backup)
                values = job.model_dump(exclude_none=True)
                backup_values = values.pop("backup")
                database_values = backup_values.pop("configuration_database")
                lines = [f"{key} = {json.dumps(value)}" for key, value in values.items()]
                lines.append("[backup]")
                lines.extend(f"{key} = {json.dumps(value)}" for key, value in backup_values.items())
                lines.append("[backup.configuration_database]")
                lines.extend(
                    f"{key} = {json.dumps(value)}" for key, value in database_values.items()
                )
                write_private(job_profile, "\n".join(lines) + "\n")
                first = subprocess.run(
                    [*cli, "create", "--config", str(job_profile)],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=90,
                )
                assert first.returncode != 0
                assert "backup_approval_required" in first.stderr

                def status_command() -> dict[str, Any]:
                    shown = subprocess.run(
                        [*cli, "status", "--config", str(job_profile)],
                        capture_output=True,
                        text=True,
                        check=True,
                        timeout=30,
                    )
                    value: dict[str, Any] = json.loads(shown.stdout)
                    return value

                # The operator can abandon exactly this waiting backup, one time. The next
                # job then starts a new backup, which waits for its own approval.
                abandoned_id = status_command()["pendingBackup"]["backupId"]
                for identifier, code in (
                    (str(uuid4()), 7),
                    (abandoned_id, 0),
                    (abandoned_id, 7),
                ):
                    abandoned = subprocess.run(
                        [
                            *(*cli, "abandon", "--config", str(job_profile)),
                            *("--backup-id", identifier),
                        ],
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=30,
                    )
                    assert abandoned.returncode == code, abandoned.stderr
                stopped = status_command()
                assert stopped["latestAttempt"]["status"] == "abandoned"
                assert "pendingBackup" not in stopped and stopped["rpoMet"] is False
                second = subprocess.run(
                    [*cli, "create", "--config", str(job_profile)],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=90,
                )
                assert second.returncode != 0
                assert "backup_approval_required" in second.stderr
                pending_status = status_command()
                assert pending_status["pendingBackup"]["backupId"] != abandoned_id
                claims_before += 1  # The abandoned backup keeps its own unused request.
                assert pending_status["latestAttempt"]["status"] == "pending_approval"
                assert pending_status["rpoMet"] is False
                pending_backup_id = str(UUID(pending_status["pendingBackup"]["backupId"]))
                assert pending_status["pendingBackup"]["pendingApprovals"] >= 1
                assert not list(directory.glob("*.age"))
                assert not list(directory.glob("*.age.part"))
                assert not list(directory.glob("*.sig"))
                with e.operator.begin() as connection:
                    proposed = list(
                        connection.execute(
                            text(
                                "SELECT record FROM control.configuration_claims WHERE "
                                "recipient_principal_id=:recipient AND "
                                "record->>'operation'='configuration.backup' AND "
                                "record->>'backupId'=:backup ORDER BY claim_id"
                            ),
                            {"recipient": backup.principal_id, "backup": pending_backup_id},
                        ).scalars()
                    )
                assert len(proposed) == pending_status["pendingBackup"]["pendingApprovals"]
                approvals = ApprovalStore(e.authority.store)
                for claim in proposed:
                    assert claim["state"] == "pending"
                    approval_id = UUID(claim["approvalId"])
                    approval_ids.append(approval_id)
                    record = approvals.read(case.owner, approval_id)
                    assert record["binding"]["context"]["backupId"] == pending_backup_id
                    assert record["binding"]["actionId"] == claim["actionId"]
                    approvals.change(
                        case.owner,
                        approval_id,
                        rfc8785.dumps(
                            {
                                "commandId": str(uuid4()),
                                "approvalId": str(approval_id),
                                "expectedRevision": record["revision"],
                                "command": "grant",
                            }
                        ),
                    )
                resumed = subprocess.run(
                    [*cli, "create", "--config", str(job_profile)],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=90,
                )
                assert resumed.returncode == 0, resumed.stderr
                created = json.loads(resumed.stdout)
                assert created["backupId"] == pending_backup_id
                for approval_id in approval_ids:
                    assert approvals.read(case.owner, approval_id)["state"] == "consumed"
            else:
                created = run_backup_job(job)
            status = backup_job_status(job)
            assert status["latestAttempt"]["status"] == "succeeded"
            assert status["latestVerified"]["backupId"] == created["backupId"]
            assert status["rpoMet"] is True
            assert "pendingBackup" not in status
        else:
            with NetworkBackupSource(exporter, profile_file=backup.profile_file) as source:
                with StreamingSnapshot(
                    exporter, configuration_seconds=600, lock_file=lock_file, network_source=source
                ) as snapshot:
                    created = create_backup(
                        snapshot,
                        settings,
                        age_binary=age,
                        recipients=(recipient,),
                        signing_key_file=signing_key,
                        signing_key_id="network-owner-test",
                    )
        assert created["status"] == "created"
        assert verify_backup(settings, UUID(created["backupId"]))["status"] == "authenticated"
        plaintext = subprocess.run(
            [
                str(age),
                "-d",
                "-i",
                str(identity_file),
                str(directory / f"{created['backupId']}.age"),
            ],
            capture_output=True,
            check=True,
            timeout=15,
        ).stdout
        records = [json.loads(chunk) for chunk in plaintext.splitlines()]
        exported = next(
            record["row"]
            for record in records
            if record["table"] == "network_configuration_bodies"
            and record["row"]["body_id"] == str(copy_id)
        )
        assert exported["body"] == body
        binding = next(
            entry
            for entry in (
                json.loads(line)
                for line in (directory / f"{created['backupId']}.bindings.jsonl")
                .read_bytes()
                .splitlines()
            )
            if entry["bodyId"] == str(copy_id)
        )
        assert records[0]["row"]["authorityRef"] == {
            "kind": "network",
            "id": configured.network_id,
        }
        assert binding["authorityRef"] == {"kind": "agent", "id": str(provider)}
        assert binding["originalOwnerId"] == e.agent_settings.owner_id
        assert datetime.fromisoformat(binding["originalCollectedAt"]) == original["collected_at"]
        assert datetime.fromisoformat(binding["originalDeleteBy"]) == original["original_delete_by"]
        assert datetime.fromisoformat(binding["firstCollectedAt"]) == stored["collected_at"]
        assert (
            datetime.fromisoformat(binding["receiverOriginalDeleteBy"])
            == stored["original_delete_by"]
        )
        assert datetime.fromisoformat(binding["firstCollectedAt"]) > datetime.fromisoformat(
            binding["originalCollectedAt"]
        )
        assert (
            datetime.fromisoformat(records[0]["row"]["deleteBy"])
            <= datetime.fromisoformat(binding["deleteBy"])
            <= stored["effective_delete_by"]
        )
        with e.operator.begin() as connection:
            claims = list(
                connection.execute(
                    text(
                        "SELECT record FROM control.configuration_claims WHERE "
                        "recipient_principal_id=:recipient AND body_id=:body "
                        "AND record->>'operation'='configuration.backup'"
                    ),
                    {"recipient": backup.principal_id, "body": original["body_id"]},
                ).scalars()
            )
        assert len(claims) == claims_before + 1
        [claimed] = [claim for claim in claims if claim["backupId"] == created["backupId"]]
        assert claimed["state"] == "claimed"
        assert claimed["recipientPrincipalId"] == str(backup.principal_id)
        if scenario in {
            "owner_expiry",
            "owner_expiry_unconfigured",
            "owner_expiry_unsynchronised",
            "receiver_expiry_unconfigured",
            "receiver_expiry_unsynchronised",
        }:
            from mycelial.services.backup_rotation import rotate_backups

            lookup = {"networkId": configured.network_id, "configurationRef": reference}
            initial_metadata = backup.client.retention(lookup)
            assert initial_metadata["state"] == "active"
            with e.operator.begin() as connection:
                source_period = connection.execute(
                    text(
                        "SELECT configuration_seconds FROM control.retention_policy WHERE singleton"
                    )
                ).scalar_one()
            assert type(source_period) is int and source_period > 1
            shorter = e.agent_settings.model_copy(update={"configuration_retention_seconds": 1})
            restored = e.agent_settings.model_copy(
                update={"configuration_retention_seconds": source_period}
            )
            unconfigured = scenario == "owner_expiry_unconfigured"
            unsynchronised = scenario == "owner_expiry_unsynchronised"
            receiver_unconfigured = scenario == "receiver_expiry_unconfigured"
            receiver_unsynchronised = scenario == "receiver_expiry_unsynchronised"
            source_after = restored
            expected_state = "expired"
            if unconfigured:
                source_after = restored.model_copy(update={"configuration_retention_seconds": None})
                expected_state = "unconfigured"
            elif unsynchronised:
                local_period = backup.settings.configuration_retention_seconds
                assert type(local_period) is int
                raised_period = max(source_period, local_period) * 2
                assert raised_period <= 2147483647
                source_after = restored.model_copy(
                    update={"configuration_retention_seconds": raised_period}
                )
                expected_state = "policy_sync_required"
            try:
                with e.operator.begin() as connection:
                    configure_retention(connection, shorter)
                time.sleep(1.1)
                with e.pools.ordinary.begin() as connection:
                    removals = list(
                        connection.execute(
                            text("SELECT * FROM control.cleanup_expired_configurations(64)")
                        ).mappings()
                    )
                    assert any(
                        row["kind"] == "configuration_body"
                        and row["record_key"] == str(original["body_id"])
                        and row["removed"]
                        for row in removals
                    )
                    assert (
                        connection.execute(
                            text(
                                "SELECT count(*) FROM payload.definition_bodies WHERE body_id=:body"
                            ),
                            {"body": original["body_id"]},
                        ).scalar_one()
                        == 0
                    )
                with e.operator.begin() as connection:
                    floor_before = connection.execute(
                        text(
                            "SELECT effective_delete_by FROM control.configuration_retention "
                            "WHERE body_id=:body"
                        ),
                        {"body": original["body_id"]},
                    ).scalar_one()
                    configure_retention(connection, source_after)
                expired_metadata = backup.client.retention(lookup)
                assert expired_metadata["state"] == expected_state
                assert (
                    expired_metadata["originalCollectedAt"]
                    == initial_metadata["originalCollectedAt"]
                )
                assert expired_metadata["originalDeleteBy"] == initial_metadata["originalDeleteBy"]
                assert datetime.fromisoformat(expired_metadata["deleteBy"]) < datetime.now(UTC)
                assert datetime.fromisoformat(expired_metadata["deleteBy"]) == floor_before
                assert datetime.fromisoformat(created["deleteBy"]) > datetime.now(UTC)
                if receiver_unconfigured or receiver_unsynchronised:
                    receiver_period = None if receiver_unconfigured else 1200
                    # Change only the operator's SQL profile. The verifier's
                    # protected local profile stays at 600, with unchanged
                    # receiver original/effective floors still in the future.
                    with operator.begin() as connection:
                        configure_retention(
                            connection,
                            configured.model_copy(
                                update={"configuration_retention_seconds": receiver_period}
                            ),
                        )
                        assert (
                            connection.execute(
                                text(
                                    "SELECT configuration_seconds FROM control.retention_policy "
                                    "WHERE singleton"
                                )
                            ).scalar_one()
                            == receiver_period
                        )
                    assert settings.configuration_retention_seconds == 600
                    assert stored["effective_delete_by"] > datetime.now(UTC)
                    reason = (
                        "configuration_retention_unconfigured"
                        if receiver_unconfigured
                        else "configuration_policy_sync_required"
                    )
                    with pytest.raises(ServiceFault, match=reason) as receiver_denied:
                        verify_backup(settings, UUID(created["backupId"]))
                    assert receiver_denied.value.status == 503
                elif unconfigured or unsynchronised:
                    with pytest.raises(
                        ServiceFault, match="backup_configuration_unavailable"
                    ) as denied:
                        verify_backup(settings, UUID(created["backupId"]))
                    assert denied.value.status == 503
                else:
                    with pytest.raises(ServiceFault, match="backup_expired") as expired:
                        verify_backup(settings, UUID(created["backupId"]))
                    assert expired.value.status == 410
                with e.operator.begin() as connection:
                    assert (
                        connection.execute(
                            text(
                                "SELECT count(*) FROM control.configuration_claims WHERE "
                                "recipient_principal_id=:recipient AND body_id=:body "
                                "AND record->>'operation'='configuration.backup'"
                            ),
                            {"recipient": backup.principal_id, "body": original["body_id"]},
                        ).scalar_one()
                        == claims_before + 1
                    )
                    source_clocks = connection.execute(
                        text(
                            "SELECT collected_at,original_delete_by,effective_delete_by,"
                            "EXISTS(SELECT 1 FROM control.retention_quarantine q "
                            "WHERE q.kind='configuration_body' AND q.record_key=:key) "
                            "AS quarantined "
                            "FROM control.configuration_retention WHERE body_id=:body"
                        ),
                        {"body": original["body_id"], "key": str(original["body_id"])},
                    ).one()
                    assert source_clocks.collected_at == original["collected_at"]
                    assert source_clocks.original_delete_by == original["original_delete_by"]
                    assert source_clocks.effective_delete_by == floor_before
                    assert source_clocks.quarantined is False
                with operator.begin() as connection:
                    receiver_clocks = connection.execute(
                        text(
                            "SELECT collected_at,original_delete_by,effective_delete_by FROM "
                            "control.network_configuration_retention WHERE body_id=:copy"
                        ),
                        {"copy": copy_id},
                    ).one()
                    assert dict(receiver_clocks._mapping) == stored
                rotated = rotate_backups(settings)
                assert rotated["removedBackups"] == 1
                assert not list(directory.glob(f"{created['backupId']}.*"))
                # Only after the archive assertions, propagate the authenticated
                # source floor to this one fixture copy and use fixed cleanup.
                # Never retrofit original clocks or rebind an unknown legacy row.
                with operator.begin() as connection:
                    if receiver_unconfigured or receiver_unsynchronised:
                        configure_retention(connection, configured)
                    connection.execute(
                        text(
                            "UPDATE control.network_configuration_retention SET "
                            "effective_delete_by=least(effective_delete_by,:until) "
                            "WHERE body_id=:copy"
                        ),
                        {
                            "copy": copy_id,
                            "until": datetime.fromisoformat(expired_metadata["deleteBy"]),
                        },
                    )
                    copied_removals = list(
                        connection.execute(
                            text("SELECT * FROM control.cleanup_expired_network_configurations(64)")
                        ).mappings()
                    )
                    assert any(
                        row["record_key"] == str(copy_id) and row["removed"]
                        for row in copied_removals
                    )
                    after = connection.execute(
                        text(
                            "SELECT collected_at,original_delete_by FROM "
                            "control.network_configuration_retention WHERE body_id=:copy"
                        ),
                        {"copy": copy_id},
                    ).one()
                    assert after.collected_at == stored["collected_at"]
                    assert after.original_delete_by == stored["original_delete_by"]
                with e.operator.begin() as connection:
                    assert (
                        connection.execute(
                            text(
                                "SELECT count(*) FROM control.configuration_claims WHERE "
                                "recipient_principal_id=:recipient AND body_id=:body "
                                "AND record->>'operation'='configuration.backup'"
                            ),
                            {"recipient": backup.principal_id, "body": original["body_id"]},
                        ).scalar_one()
                        == claims_before + 1
                    )
            finally:
                with e.operator.begin() as connection:
                    configure_retention(connection, restored)
        if scenario == "approval_resume":
            following = subprocess.run(
                [*cli, "create", "--config", str(job_profile)],
                capture_output=True,
                text=True,
                check=False,
                timeout=90,
            )
            assert following.returncode != 0
            assert "backup_approval_required" in following.stderr
            following_status = backup_job_status(job)
            assert following_status["latestAttempt"]["status"] == "pending_approval"
            assert following_status["rpoMet"] is False
            assert following_status["latestVerified"]["backupId"] == pending_backup_id
            next_backup = str(UUID(following_status["pendingBackup"]["backupId"]))
            assert next_backup != pending_backup_id
            with e.operator.begin() as connection:
                next_claims = list(
                    connection.execute(
                        text(
                            "SELECT record FROM control.configuration_claims WHERE "
                            "recipient_principal_id=:recipient AND record->>'backupId'=:backup"
                        ),
                        {"recipient": backup.principal_id, "backup": next_backup},
                    ).scalars()
                )
            assert next_claims and all(claim["state"] == "pending" for claim in next_claims)
            assert all(UUID(claim["approvalId"]) not in approval_ids for claim in next_claims)
            assert {path.stem for path in directory.glob("*.age")} == {pending_backup_id}
    finally:
        with operator.begin() as connection:
            configure_retention(connection, e.network_settings)
        operator.dispose()
