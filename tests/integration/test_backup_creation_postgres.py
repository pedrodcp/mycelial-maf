"""Create genuine encrypted backups from the installed read-only snapshot seam."""

from __future__ import annotations

import base64
import json
import os
import platform
import secrets
import subprocess
import sys
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from tests.integration.test_policy_postgres import Environment, environment
from tools.identity_fixture import write_private

__all__ = ["environment"]
pytestmark = pytest.mark.skipif(
    os.environ.get("MYCELIAL_BACKUP_CREATION_INTEGRATION") != "1" or platform.system() != "Linux",
    reason="requires installed PostgreSQL exporter and explicitly provisioned maintained age",
)


@pytest.fixture
def creation_inputs(
    environment: Environment,
    tmp_path: Path,
) -> dict[str, Any]:
    """Provision real snapshot, encryption and independent signing authorities."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.backup_settings import BackupSettings

    e = environment
    age = Path(os.environ["MYCELIAL_AGE_BINARY"])
    keygen = age.with_name("age-keygen")
    identity = tmp_path / "recipient.identity"
    subprocess.run([str(keygen), "-o", str(identity)], check=True, capture_output=True, timeout=15)
    recipient = (
        subprocess.run(
            [str(keygen), "-y", str(identity)], check=True, capture_output=True, timeout=15
        )
        .stdout.decode()
        .strip()
    )
    signer = Ed25519PrivateKey.generate()
    signing_key = tmp_path / "signing.key"
    write_private(signing_key, base64.b64encode(signer.private_bytes_raw()).decode())
    registry = tmp_path / "trusted-signers.json"
    registry.write_text(
        json.dumps(
            {
                "version": 1,
                "signers": [
                    {
                        "keyId": "creation-owner-2026",
                        "authorityRef": {"kind": "agent", "id": e.settings.instance_id},
                        "publicKey": base64.b64encode(
                            signer.public_key().public_bytes_raw()
                        ).decode(),
                    }
                ],
            }
        )
    )
    registry.chmod(0o600)
    directory = tmp_path / "backups"
    directory.mkdir(mode=0o700)
    settings = BackupSettings(
        version=1,
        directory=str(directory),
        authority_kind="agent",
        authority_id=e.settings.instance_id,
        trusted_signers_file=str(registry),
    )
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={
            "role": "backup_create_" + uuid4().hex[:20],
            "password_file": str(password),
        }
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    return dict(
        environment=e,
        age=age,
        identity=identity,
        recipient=recipient,
        signing_key=signing_key,
        directory=directory,
        settings=settings,
        exporter=exporter,
        lock_file=lock_file,
    )


def test_operator_creates_authenticated_encrypted_snapshot_without_plaintext_archive(
    creation_inputs: dict[str, Any],
) -> None:
    """An independently decrypted age object contains the real completed control export."""
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.control_exports import StreamingSnapshot

    e = creation_inputs["environment"]
    age = creation_inputs["age"]
    identity = creation_inputs["identity"]
    recipient = creation_inputs["recipient"]
    signing_key = creation_inputs["signing_key"]
    directory = creation_inputs["directory"]
    settings = creation_inputs["settings"]
    exporter = creation_inputs["exporter"]
    lock_file = creation_inputs["lock_file"]
    with StreamingSnapshot(
        exporter,
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=lock_file,
    ) as snapshot:
        assert snapshot.configuration_bindings == []
        header = snapshot.header
        result = create_backup(
            snapshot,
            settings,
            age_binary=age,
            recipients=(recipient,),
            signing_key_file=signing_key,
            signing_key_id="creation-owner-2026",
        )
    backup_id = UUID(result["backupId"])
    assert verify_backup(settings, backup_id) == {
        "backupId": str(backup_id),
        "status": "authenticated",
        "deleteBy": header["deleteBy"],
    }
    assert {path.name for path in directory.iterdir()} == {
        f"{backup_id}.age",
        f"{backup_id}.manifest.json",
        f"{backup_id}.sig",
    }
    decrypted = subprocess.run(
        [str(age), "-d", "-i", str(identity), str(directory / f"{backup_id}.age")],
        check=True,
        capture_output=True,
        timeout=15,
    ).stdout
    rows = [json.loads(line) for line in decrypted.splitlines()]
    assert rows[0] == {"table": "__header__", "row": header}
    assert any(row["table"] == "instance" for row in rows)
    assert any(row["table"] == "principals" for row in rows)
    assert all(row["table"] != "configuration_bodies" for row in rows)
    assert all(path.stat().st_mode & 0o077 == 0 for path in directory.iterdir())


def test_creation_denies_symlink_in_backup_storage_without_following_or_publishing(
    creation_inputs: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Untrusted directory entries cannot escape custody or be ignored by admission."""
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.settings import ServiceFault

    values = creation_inputs
    outside = tmp_path / "outside-private-content"
    outside.write_bytes(b"private-content-must-not-be-followed-or-deleted")
    directory = values["directory"]
    unsafe = directory / "unknown-object.age"
    unsafe.symlink_to(outside)
    with StreamingSnapshot(
        values["exporter"],
        configuration_seconds=values["environment"].settings.configuration_retention_seconds,
        lock_file=values["lock_file"],
    ) as snapshot:
        with pytest.raises(ServiceFault, match="^unsafe_backup_directory$"):
            create_backup(
                snapshot,
                values["settings"],
                age_binary=values["age"],
                recipients=(values["recipient"],),
                signing_key_file=values["signing_key"],
                signing_key_id="creation-owner-2026",
            )
    assert {path.name for path in directory.iterdir()} == {unsafe.name}
    assert outside.read_bytes() == b"private-content-must-not-be-followed-or-deleted"


def test_creation_executes_inspected_age_inode_after_path_replacement(
    creation_inputs: dict[str, Any],
    tmp_path: Path,
) -> None:
    """A version-check pathname swap cannot redirect the plaintext encryption pipe."""
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.control_exports import StreamingSnapshot

    values = creation_inputs
    executable = tmp_path / "provisioned-age"
    replacement = tmp_path / "replacement-age"
    stolen = tmp_path / "attacker-received-plaintext"
    replacement.write_text(
        f"#!{sys.executable}\n"
        "import pathlib, sys\n"
        f"pathlib.Path({str(stolen)!r}).write_bytes(sys.stdin.buffer.read())\n"
        "sys.exit(37)\n"
    )
    replacement.chmod(0o700)
    executable.write_text(
        f"#!{sys.executable}\n"
        "import os, subprocess, sys\n"
        "if sys.argv[1:] == ['--version']:\n"
        f"    result = subprocess.run([{str(values['age'])!r}, '--version'], check=False)\n"
        f"    os.replace({str(replacement)!r}, {str(executable)!r})\n"
        "    sys.exit(result.returncode)\n"
        f"os.execv({str(values['age'])!r}, [{str(values['age'])!r}, *sys.argv[1:]])\n"
    )
    executable.chmod(0o700)
    with StreamingSnapshot(
        values["exporter"],
        configuration_seconds=values["environment"].settings.configuration_retention_seconds,
        lock_file=values["lock_file"],
    ) as snapshot:
        result = create_backup(
            snapshot,
            values["settings"],
            age_binary=executable,
            recipients=(values["recipient"],),
            signing_key_file=values["signing_key"],
            signing_key_id="creation-owner-2026",
        )
    assert not stolen.exists()
    assert verify_backup(values["settings"], UUID(result["backupId"]))["status"] == "authenticated"


def test_failed_creation_preserves_foreign_object_that_won_temporary_name_collision(
    creation_inputs: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Rollback owns successfully created files, never a name merely attempted with O_EXCL."""
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.settings import ServiceFault

    values = creation_inputs
    executable = tmp_path / "collision-age"
    observed = tmp_path / "collision-name"
    directory = values["directory"]
    signing_key_before = values["signing_key"].read_bytes()
    executable.write_text(
        f"#!{sys.executable}\n"
        "import os, pathlib, sys\n"
        "if sys.argv[1:] != ['--version']:\n"
        f"    directory = pathlib.Path({str(directory)!r})\n"
        "    cipher, = directory.glob('.*.age.part')\n"
        "    prefix = cipher.name.removesuffix('.age.part')\n"
        "    foreign = directory / (prefix + '.manifest.json.part')\n"
        "    descriptor = os.open(foreign, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)\n"
        "    with os.fdopen(descriptor, 'wb') as output:\n"
        "        output.write(b'foreign-object-created-by-another-actor')\n"
        f"    pathlib.Path({str(observed)!r}).write_text(foreign.name)\n"
        f"os.execv({str(values['age'])!r}, [{str(values['age'])!r}, *sys.argv[1:]])\n"
    )
    executable.chmod(0o700)
    with StreamingSnapshot(
        values["exporter"],
        configuration_seconds=values["environment"].settings.configuration_retention_seconds,
        lock_file=values["lock_file"],
    ) as snapshot:
        with pytest.raises(ServiceFault, match="^backup_creation_failed$"):
            create_backup(
                snapshot,
                values["settings"],
                age_binary=executable,
                recipients=(values["recipient"],),
                signing_key_file=values["signing_key"],
                signing_key_id="creation-owner-2026",
            )
    foreign = directory / observed.read_text()
    assert foreign.read_bytes() == b"foreign-object-created-by-another-actor"
    assert {path.name for path in directory.iterdir()} == {foreign.name}
    assert values["signing_key"].read_bytes() == signing_key_before
