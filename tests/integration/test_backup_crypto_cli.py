"""Exercise owner backup authentication through the installed operator CLI."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mycelial.services.backup_crypto import verify_backup
from mycelial.services.backup_settings import BackupSettings, load_backup_settings
from mycelial.services.settings import DatabaseSettings, ServiceFault

pytestmark = pytest.mark.skipif(
    os.environ.get("MYCELIAL_BACKUP_INTEGRATION") != "1",
    reason="requires an explicitly provisioned maintained age binary",
)


@pytest.fixture
def signed_backup(tmp_path: Path) -> dict[str, Any]:
    """Create independently encrypted and signed synthetic owner material."""
    age = Path(os.environ["MYCELIAL_AGE_BINARY"])
    keygen = age.with_name("age-keygen")
    identity = tmp_path / "identity.txt"
    subprocess.run([str(keygen), "-o", str(identity)], capture_output=True, check=True, timeout=15)
    recipient = (
        subprocess.run(
            [str(keygen), "-y", str(identity)], capture_output=True, check=True, timeout=15
        )
        .stdout.decode()
        .strip()
    )
    directory = tmp_path / "backups"
    directory.mkdir(mode=0o700)
    backup_id = str(uuid4())
    authority_id = str(uuid4())
    plaintext = b'{"syntheticControlDefinition":"owner-only-sentinel"}\n'
    cipher = subprocess.run(
        [str(age), "-r", recipient], input=plaintext, capture_output=True, check=True, timeout=15
    ).stdout
    (directory / f"{backup_id}.age").write_bytes(cipher)
    signer = Ed25519PrivateKey.generate()
    registry = tmp_path / "trusted-signers.json"
    registry.write_text(
        json.dumps(
            {
                "version": 1,
                "signers": [
                    {
                        "keyId": "owner-2026",
                        "authorityRef": {"kind": "agent", "id": authority_id},
                        "publicKey": base64.b64encode(
                            signer.public_key().public_bytes_raw()
                        ).decode(),
                    }
                ],
            }
        )
    )
    registry.chmod(0o600)
    now = datetime.now(UTC).replace(microsecond=0)
    envelope: dict[str, Any] = {
        "manifest": {
            "backupId": backup_id,
            "authorityRef": {"kind": "agent", "id": authority_id},
            "createdAt": (now - timedelta(seconds=10)).isoformat().replace("+00:00", "Z"),
            "deleteBy": (now + timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
            "schemaRevision": "0026",
            "buildVersion": "0.1.0.dev0",
            "controlContentSha256": hashlib.sha256(plaintext).hexdigest(),
            "payloadIncluded": False,
            "ciphertextSha256": hashlib.sha256(cipher).hexdigest(),
            "tableSetVersion": "control-v1",
            "signingKeyId": "owner-2026",
        },
        "configurationBindings": [],
    }
    canonical = rfc8785.dumps(envelope)
    (directory / f"{backup_id}.manifest.json").write_bytes(canonical)
    (directory / f"{backup_id}.sig").write_bytes(
        signer.sign(b"mycelial-control-backup-v1\x00" + canonical)
    )
    config = tmp_path / "backup.toml"
    config.write_text(
        f"version = 1\ndirectory = {json.dumps(str(directory))}\n"
        f'authority_kind = "agent"\nauthority_id = "{authority_id}"\n'
        f"trusted_signers_file = {json.dumps(str(registry))}\n"
    )
    config.chmod(0o600)
    return {
        "config": config,
        "backup_id": backup_id,
        "directory": directory,
        "envelope": envelope,
        "signer": signer,
        "registry": registry,
    }


def _verify(backup: dict[str, Any]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "mycelial",
            "backup",
            "verify",
            "--config",
            str(backup["config"]),
            "--backup-id",
            backup["backup_id"],
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def test_operator_verifies_owner_authenticated_ciphertext(signed_backup: dict[str, Any]) -> None:
    result = _verify(signed_backup)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "backupId": signed_backup["backup_id"],
        "status": "authenticated",
        "deleteBy": signed_backup["envelope"]["manifest"]["deleteBy"],
    }
    assert "owner-only-sentinel" not in result.stdout + result.stderr


def test_operator_rejects_signature_from_a_key_outside_independent_trust(
    signed_backup: dict[str, Any],
) -> None:
    registry = signed_backup["registry"]
    trust = json.loads(registry.read_text())
    trust["signers"][0]["publicKey"] = base64.b64encode(
        Ed25519PrivateKey.generate().public_key().public_bytes_raw()
    ).decode()
    registry.write_text(json.dumps(trust))
    result = _verify(signed_backup)
    assert result.returncode == 3
    assert result.stdout == ""
    assert result.stderr == "Backup operation failed: invalid_backup_signature.\n"


def test_operator_rejects_corrupted_ciphertext(signed_backup: dict[str, Any]) -> None:
    cipher = signed_backup["directory"] / f"{signed_backup['backup_id']}.age"
    contents = cipher.read_bytes()
    cipher.write_bytes(contents[:-1] + bytes([contents[-1] ^ 1]))
    result = _verify(signed_backup)
    assert result.returncode == 3
    assert result.stdout == ""
    assert result.stderr == "Backup operation failed: backup_ciphertext_mismatch.\n"


def test_operator_rejects_expired_owner_signed_backup(signed_backup: dict[str, Any]) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    envelope = signed_backup["envelope"]
    envelope["manifest"]["createdAt"] = (
        (now - timedelta(hours=2)).isoformat().replace("+00:00", "Z")
    )
    envelope["manifest"]["deleteBy"] = (now - timedelta(hours=1)).isoformat().replace("+00:00", "Z")
    canonical = rfc8785.dumps(envelope)
    directory = signed_backup["directory"]
    backup_id = signed_backup["backup_id"]
    (directory / f"{backup_id}.manifest.json").write_bytes(canonical)
    (directory / f"{backup_id}.sig").write_bytes(
        signed_backup["signer"].sign(b"mycelial-control-backup-v1\x00" + canonical)
    )
    result = _verify(signed_backup)
    assert result.returncode == 6
    assert result.stdout == ""
    assert result.stderr == "Backup operation failed: backup_expired.\n"


def test_operator_rejects_symlinked_archive_object(signed_backup: dict[str, Any]) -> None:
    cipher = signed_backup["directory"] / f"{signed_backup['backup_id']}.age"
    moved = cipher.with_suffix(".outside")
    cipher.rename(moved)
    cipher.symlink_to(moved)
    result = _verify(signed_backup)
    assert result.returncode == 2
    assert result.stdout == ""
    assert result.stderr == "Backup operation failed: invalid_backup_object.\n"


def test_operator_rejects_backup_for_another_configured_authority(
    signed_backup: dict[str, Any],
) -> None:
    config = signed_backup["config"]
    authority = signed_backup["envelope"]["manifest"]["authorityRef"]["id"]
    config.write_text(config.read_text().replace(authority, str(uuid4())))
    result = _verify(signed_backup)
    assert result.returncode == 3
    assert result.stdout == ""
    assert result.stderr == "Backup operation failed: backup_authority_mismatch.\n"


def test_verification_finishing_after_expiry_returns_no_authenticated_result(
    signed_backup: dict[str, Any],
) -> None:
    manifest = signed_backup["envelope"]["manifest"]
    clock = iter(
        [
            datetime.fromisoformat(manifest["createdAt"]) + timedelta(seconds=5),
            datetime.fromisoformat(manifest["deleteBy"]) + timedelta(seconds=1),
        ]
    )
    with pytest.raises(ServiceFault, match="^backup_expired$"):
        verify_backup(
            load_backup_settings(signed_backup["config"]),
            UUID(signed_backup["backup_id"]),
            clock=lambda: next(clock),
        )


def test_sdk_rejects_signer_registry_custody_inside_backup_storage(
    signed_backup: dict[str, Any],
) -> None:
    registry = signed_backup["directory"] / "trusted-signers.json"
    registry.write_bytes(signed_backup["registry"].read_bytes())
    registry.chmod(0o600)
    authority = signed_backup["envelope"]["manifest"]["authorityRef"]
    with pytest.raises(ServiceFault, match="^invalid_backup_configuration$"):
        settings = BackupSettings(
            version=1,
            directory=str(signed_backup["directory"]),
            authority_kind=authority["kind"],
            authority_id=authority["id"],
            trusted_signers_file=str(registry),
        )
        verify_backup(settings, UUID(signed_backup["backup_id"]))


@pytest.mark.parametrize("archive_field", ["password_file", "ca_file"])
def test_current_configuration_trust_cannot_come_from_backup_objects(
    signed_backup: dict[str, Any], archive_field: str
) -> None:
    settings = load_backup_settings(signed_backup["config"])
    outside = signed_backup["config"].parent
    paths = {"password_file": str(outside / "password"), "ca_file": str(outside / "ca.pem")}
    paths[archive_field] = str(signed_backup["directory"] / archive_field)
    for name in paths.values():
        Path(name).write_text("synthetic-current-policy-trust\n")
        Path(name).chmod(0o600)
    settings = settings.model_copy(
        update={
            "configuration_database": DatabaseSettings(
                host="localhost",
                name="configuration",
                role="exporter",
                password_file=paths["password_file"],
                ca_file=paths["ca_file"],
            ),
            "configuration_retention_seconds": 3600,
        }
    )
    with pytest.raises(ServiceFault, match="^invalid_backup_configuration$"):
        verify_backup(settings, UUID(signed_backup["backup_id"]))
