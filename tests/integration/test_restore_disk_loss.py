"""Measure component recovery after destroying only an owned source DB volume."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import platform
import secrets
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.backup_creation import create_backup
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.backup_settings import BackupSettings
from mycelial.services.control_exports import StreamingSnapshot
from mycelial.services.database import create_pool
from mycelial.services.operator import provision_database
from tools.identity_fixture import write_private
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicitly isolated TLS PostgreSQL disk-loss and age drill",
    ),
]


def _cli(*arguments: str) -> dict[str, Any]:
    """Call a fresh installed operator process and return only bounded public JSON."""
    result = subprocess.run(
        [sys.executable, "-m", "mycelial", "backup", *arguments],
        text=True,
        capture_output=True,
        check=False,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    assert len(result.stdout.encode()) <= 1048576
    value = json.loads(result.stdout)
    assert isinstance(value, dict)
    return value


def test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage(
    tmp_path: Path,
) -> None:
    """Real disk loss preserves independent custody; a stale backup stays quarantined."""
    journal = RecoveryJournalFixture.start()
    source = target = None
    operator = reader_pool = None
    try:
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, migrator = source.provision(
            "drill_source",
            owner=uuid4().int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 1, control=False)
        action, claim = uuid4(), uuid4()
        private_payload = "excluded-disk-loss-payload-" + uuid4().hex
        raw_body = rfc8785.dumps({"parameters": {"value": private_payload}})
        digest = hashlib.sha256(raw_body).hexdigest()
        with operator.begin() as connection:
            # Explicit compatibility records represent unknown effects and held
            # capacity. They do not claim that this drill launched a real worker.
            connection.execute(
                text(
                    "UPDATE control.work_capacity SET pending=0,running=2,"
                    "return_reserved=2 WHERE singleton"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO control.broker_actions(action_id,job_id,task_id,operation_id,"
                    "generation,action_key_sha256,request_sha256,body_sha256,claim_id,"
                    "claimed_at,state) VALUES(:action,:job,:task,:operation,1,:digest,:digest,"
                    ":digest,:claim,clock_timestamp(),'uncertain')"
                ),
                {
                    "action": action,
                    "job": uuid4(),
                    "task": uuid4(),
                    "operation": uuid4(),
                    "digest": digest,
                    "claim": claim,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO payload.broker_actions(action_id,body) "
                    "VALUES(:id,CAST(:body AS jsonb))"
                ),
                {"id": action, "body": raw_body.decode()},
            )
            connection.execute(
                text(
                    "UPDATE control.storage_usage SET control_bytes=control_bytes+4096,"
                    "payload_bytes=payload_bytes+:size WHERE singleton"
                ),
                {"size": len(raw_body)},
            )
            assert connection.execute(
                text("SELECT body FROM payload.broker_actions WHERE action_id=:id"),
                {"id": action},
            ).scalar_one() == json.loads(raw_body)
        age = Path(os.environ["MYCELIAL_AGE_BINARY"])
        identity = tmp_path / "owner.identity"
        subprocess.run(
            [str(age.with_name("age-keygen")), "-o", str(identity)],
            check=True,
            capture_output=True,
            timeout=15,
        )
        recipient = subprocess.run(
            [str(age.with_name("age-keygen")), "-y", str(identity)],
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        ).stdout.strip()
        signer = Ed25519PrivateKey.generate()
        signing_key = tmp_path / "backup-signing.key"
        write_private(signing_key, base64.b64encode(signer.private_bytes_raw()).decode())
        registry = tmp_path / "backup-trust.json"
        write_private(
            registry,
            json.dumps(
                {
                    "version": 1,
                    "signers": [
                        {
                            "keyId": "drill-owner-1",
                            "authorityRef": {"kind": "agent", "id": settings.instance_id},
                            "publicKey": base64.b64encode(
                                signer.public_key().public_bytes_raw()
                            ).decode(),
                        }
                    ],
                }
            ),
        )
        directory = tmp_path / "independent-backups"
        directory.mkdir(mode=0o700)
        backup = BackupSettings(
            version=1,
            directory=str(directory),
            authority_kind="agent",
            authority_id=settings.instance_id,
            trusted_signers_file=str(registry),
        )
        exporter_password = tmp_path / "source-exporter.password"
        write_private(exporter_password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "drill_exporter", "password_file": str(exporter_password)}
        )
        provision_backup_exporter(
            source.operator_settings().model_copy(update={"name": exporter.name}), exporter
        )
        lock_file = tmp_path / "uv.lock"
        write_private(lock_file, Path("uv.lock").read_bytes())
        with StreamingSnapshot(
            exporter,
            configuration_seconds=settings.configuration_retention_seconds,
            lock_file=lock_file,
        ) as snapshot:
            snapshot_at = datetime.fromisoformat(snapshot.header["createdAt"])
            created = create_backup(
                snapshot,
                backup,
                age_binary=age,
                recipients=(recipient,),
                signing_key_file=signing_key,
                signing_key_id="drill-owner-1",
            )
        backup_id = UUID(created["backupId"])
        plaintext = subprocess.run(
            [str(age), "-d", "-i", str(identity), str(directory / f"{backup_id}.age")],
            capture_output=True,
            check=True,
            timeout=30,
        ).stdout
        assert private_payload.encode() not in plaintext
        del plaintext
        # A later durable intent is independently known, while later source
        # accounting is deliberately outside this backup and capture coverage.
        transaction_id = str(uuid4())
        transition: dict[str, Any] = {
            "kind": "coordinator_fenced",
            "beforeGeneration": 0,
            "afterGeneration": 1,
            "holderId": str(uuid4()),
        }
        receipt = journal.sdk(
            "reserve",
            request={
                "transactionId": transaction_id,
                "bindingSha256": hashlib.sha256(rfc8785.dumps(transition)).hexdigest(),
                "scopes": ["fencing"],
                "entities": [{"family": "coordinator", "id": settings.instance_id}],
            },
        )
        assert receipt["phase"] == "intent"
        with operator.begin() as connection:
            connection.execute(
                text("UPDATE control.work_capacity SET running=3,return_reserved=3 WHERE singleton")
            )
        operator.dispose()
        operator = None
        loss_at = datetime.now(UTC)
        recovery_started = time.monotonic()
        source.destroy_database_volume()
        surviving = journal.sdk("transaction", role="reader", transactionId=transaction_id)
        assert surviving["state"] == "pending" and surviving["intentReceipt"] == receipt
        checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert checkpoint["unresolvedCount"] == 1 and checkpoint["coverageScopes"] == []
        assert checkpoint["completeThrough"] < receipt["sequence"]
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        reader_password, writer_password = (
            tmp_path / "reader.password",
            tmp_path / "writer.password",
        )
        write_private(reader_password, secrets.token_urlsafe(32))
        write_private(writer_password, secrets.token_urlsafe(32))
        reader = target.operator_settings().model_copy(
            update={
                "name": "drill_quarantine",
                "role": "drill_reader",
                "password_file": str(reader_password),
            }
        )
        writer = reader.model_copy(
            update={"role": "drill_writer", "password_file": str(writer_password)}
        )
        provision_database(target.operator_settings(), reader, writer)
        config = tmp_path / "restore.toml"
        lines = [
            "version = 1",
            'mode = "quarantine"',
            f"age_binary = {json.dumps(str(age))}",
            f"identity_file = {json.dumps(str(identity))}",
            f"target_marker_file = {json.dumps(str(tmp_path / 'target-marker.json'))}",
        ]
        for name, values in (
            ("backup", backup.model_dump(exclude_none=True)),
            ("writer_database", writer.model_dump()),
            ("reader_database", reader.model_dump()),
        ):
            lines.extend(["", f"[{name}]"])
            lines.extend(f"{key} = {json.dumps(value)}" for key, value in values.items())
        write_private(config, "\n".join(lines) + "\n")
        imported = _cli(
            "restore", "--quarantine", "--config", str(config), "--backup-id", str(backup_id)
        )
        status = _cli("restore-status", "--config", str(config))
        assert status == imported
        assert status["state"] == "quarantined"
        assert status["ready"] is status["dispatchAllowed"] is status["egressAllowed"] is False
        assert status["payloadsUnavailable"] is True
        assert set(status["missingEvidenceScopes"]) == {
            "deletion",
            "revocation",
            "fencing",
            "accounting",
            "action",
            "child",
            "session",
            "delivery",
        }
        capacities = _cli("restore-inspect", "--config", str(config), "--family", "work_capacity")
        assert capacities["items"] == [
            {"singleton": True, "pending": 0, "running": 2, "return_reserved": 2, "revision": 1}
        ]
        actions = _cli("restore-inspect", "--config", str(config), "--family", "broker_actions")
        archived = next(row for row in actions["items"] if row["action_id"] == str(action))
        assert archived["claim_id"] == str(claim) and archived["state"] == "uncertain"
        reader_pool = create_pool(reader, 1, control=False)
        with reader_pool.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT nspname FROM pg_namespace WHERE nspname IN ('control','payload')")
                ).all()
                == []
            )
            staged = (
                connection.execute(text("SELECT record FROM quarantine.control_records"))
                .scalars()
                .all()
            )
            assert private_payload not in json.dumps(staged)
        with pytest.raises(DBAPIError) as mutation:
            with reader_pool.begin() as connection:
                connection.execute(text("DELETE FROM quarantine.control_records"))
        assert getattr(mutation.value.orig, "sqlstate", None) == "42501"
        recovery_seconds = time.monotonic() - recovery_started
        rpo_seconds = (loss_at - snapshot_at).total_seconds()
        assert 0 <= rpo_seconds <= 3600 and 0 < recovery_seconds <= 3600
        print(
            "RESTORE_DRILL_MEASUREMENTS "
            + json.dumps(
                {
                    "scope": "local-linux-component-only",
                    "sourceDatabaseVolumeDestroyed": True,
                    "independentIntentSurvived": True,
                    "controlRpoSeconds": round(rpo_seconds, 6),
                    "readOnlyRtoSeconds": round(recovery_seconds, 6),
                    "freshWorkEnabled": False,
                    "referenceHostQualified": False,
                },
                sort_keys=True,
            )
        )
    finally:
        if reader_pool is not None:
            reader_pool.dispose()
        if operator is not None:
            operator.dispose()
        if target is not None:
            target.close()
        if source is not None:
            source.close()
        journal.close()
