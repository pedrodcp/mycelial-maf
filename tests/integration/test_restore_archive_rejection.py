"""Reject untrusted, expired or incompatible archives at the quarantine restore boundary.

One real signed, encrypted control backup is created from a provisioned source
database. Each case restores an independently altered copy through the installed
operator CLI into the same fresh target. A rejected attempt must leave that target
without any committed quarantine rows, so the next case still finds it fresh, and
must never report a usable restore. A final unmodified copy proves the fixture is
otherwise restorable, so each denial is attributable to its single alteration.
"""

from __future__ import annotations

import base64
import json
import os
import platform
import secrets
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
from mycelial.services.database import create_pool, require_schema
from mycelial.services.operator import provision_database
from mycelial.services.settings import DatabaseSettings
from tools.identity_fixture import write_private
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTORE_ARCHIVE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires isolated TLS PostgreSQL and the pinned age binary",
    ),
]

SIGNATURE_DOMAIN = b"mycelial-control-backup-v1\x00"
SIGNING_KEY_ID = "restore-owner-1"


@dataclass(frozen=True)
class SignedArchive:
    """Keep the pristine archive and its external custody outside every test's copy."""

    age: Path
    identity: Path
    signer: Ed25519PrivateKey
    authority_id: str
    backup_id: UUID
    directory: Path
    registry: dict[str, Any]
    target: RestoreDrillDatabase
    writer: DatabaseSettings
    reader: DatabaseSettings


def _registry(authority_id: str, signer: Ed25519PrivateKey) -> dict[str, Any]:
    """Describe the independently held public signer trust for one authority."""
    return {
        "version": 1,
        "signers": [
            {
                "keyId": SIGNING_KEY_ID,
                "authorityRef": {"kind": "agent", "id": authority_id},
                "publicKey": base64.b64encode(signer.public_key().public_bytes_raw()).decode(),
            }
        ],
    }


@pytest.fixture(scope="module")
def archive(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SignedArchive]:
    """Create one genuine control backup and a fresh, separately provisioned target."""
    root = tmp_path_factory.mktemp("restore-archive")
    source = target = None
    try:
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, _ = source.provision(
            "rejection_source", owner=uuid4().int, agent=uuid4().int, network=uuid4().int
        )
        age = Path(os.environ["MYCELIAL_AGE_BINARY"])
        identity = root / "owner.identity"
        keygen = age.with_name("age-keygen")
        subprocess.run([str(keygen), "-o", str(identity)], check=True, capture_output=True)
        recipient = subprocess.run(
            [str(keygen), "-y", str(identity)], check=True, capture_output=True, text=True
        ).stdout.strip()
        signer = Ed25519PrivateKey.generate()
        signing_key = root / "backup-signing.key"
        write_private(signing_key, base64.b64encode(signer.private_bytes_raw()).decode())
        registry = _registry(settings.instance_id, signer)
        registry_file = root / "backup-trust.json"
        write_private(registry_file, json.dumps(registry))
        directory = root / "pristine-backups"
        directory.mkdir(mode=0o700)
        backup = BackupSettings(
            version=1,
            directory=str(directory),
            authority_kind="agent",
            authority_id=settings.instance_id,
            trusted_signers_file=str(registry_file),
        )
        exporter_password = root / "source-exporter.password"
        write_private(exporter_password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "rejection_exporter", "password_file": str(exporter_password)}
        )
        provision_backup_exporter(
            source.operator_settings().model_copy(update={"name": exporter.name}), exporter
        )
        lock_file = root / "uv.lock"
        write_private(lock_file, Path("uv.lock").read_bytes())
        with StreamingSnapshot(
            exporter,
            configuration_seconds=settings.configuration_retention_seconds,
            lock_file=lock_file,
        ) as snapshot:
            created = create_backup(
                snapshot,
                backup,
                age_binary=age,
                recipients=(recipient,),
                signing_key_file=signing_key,
                signing_key_id=SIGNING_KEY_ID,
            )
        # The source is not needed again: restore must rely only on the archive
        # and its independently held custody, never on a surviving source DB.
        source.close()
        source = None
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        reader_password, writer_password = root / "reader.password", root / "writer.password"
        write_private(reader_password, secrets.token_urlsafe(32))
        write_private(writer_password, secrets.token_urlsafe(32))
        reader = target.operator_settings().model_copy(
            update={
                "name": "rejection_quarantine",
                "role": "rejection_reader",
                "password_file": str(reader_password),
            }
        )
        writer = reader.model_copy(
            update={"role": "rejection_writer", "password_file": str(writer_password)}
        )
        provision_database(target.operator_settings(), reader, writer)
        yield SignedArchive(
            age=age,
            identity=identity,
            signer=signer,
            authority_id=settings.instance_id,
            backup_id=UUID(created["backupId"]),
            directory=directory,
            registry=registry,
            target=target,
            writer=writer,
            reader=reader,
        )
    finally:
        if target is not None:
            target.close()
        if source is not None:
            source.close()


@dataclass(frozen=True)
class Attempt:
    """Expose one restore attempt's private copy and its protected profile."""

    directory: Path
    registry: Path
    config: Path
    marker: Path
    backup_id: UUID


def _prepare(archive: SignedArchive, tmp_path: Path, authority_id: str | None = None) -> Attempt:
    """Copy the pristine archive and its custody into a test-owned private location."""
    directory = tmp_path / "backups"
    shutil.copytree(archive.directory, directory)
    directory.chmod(0o700)
    registry = tmp_path / "backup-trust.json"
    write_private(registry, json.dumps(archive.registry))
    attempt = Attempt(
        directory=directory,
        registry=registry,
        config=tmp_path / "restore.toml",
        marker=tmp_path / "target-marker.json",
        backup_id=archive.backup_id,
    )
    _write_profile(archive, attempt, authority_id=authority_id)
    return attempt


def _write_profile(
    archive: SignedArchive,
    attempt: Attempt,
    *,
    authority_id: str | None = None,
    registry: Path | None = None,
) -> None:
    """Write the protected restore profile; the archive never chooses any of it."""
    backup = BackupSettings(
        version=1,
        directory=str(attempt.directory),
        authority_kind="agent",
        authority_id=authority_id or archive.authority_id,
        trusted_signers_file=str(registry or attempt.registry),
    )
    lines = [
        "version = 1",
        'mode = "quarantine"',
        f"age_binary = {json.dumps(str(archive.age))}",
        f"identity_file = {json.dumps(str(archive.identity))}",
        f"target_marker_file = {json.dumps(str(attempt.marker))}",
    ]
    for name, values in (
        ("backup", backup.model_dump(exclude_none=True)),
        ("writer_database", archive.writer.model_dump()),
        ("reader_database", archive.reader.model_dump()),
    ):
        lines.extend(["", f"[{name}]"])
        lines.extend(f"{key} = {json.dumps(value)}" for key, value in values.items())
    attempt.config.unlink(missing_ok=True)
    write_private(attempt.config, "\n".join(lines) + "\n")


def _cli(*arguments: str) -> subprocess.CompletedProcess[str]:
    """Run a fresh installed operator process; output is bounded public text."""
    return subprocess.run(
        [sys.executable, "-m", "mycelial", "backup", *arguments],
        text=True,
        capture_output=True,
        check=False,
        timeout=120,
    )


def _restore(attempt: Attempt) -> subprocess.CompletedProcess[str]:
    return _cli(
        "restore",
        "--quarantine",
        "--config",
        str(attempt.config),
        "--backup-id",
        str(attempt.backup_id),
    )


def _resign(
    archive: SignedArchive, attempt: Attempt, change: Callable[[dict[str, Any]], None]
) -> None:
    """Re-sign an altered manifest with the genuinely trusted key.

    This isolates the check under test: signature and ciphertext remain valid, so
    only the changed signed field (expiry or catalogue) can cause the rejection.
    """
    manifest_file = attempt.directory / f"{attempt.backup_id}.manifest.json"
    envelope = json.loads(manifest_file.read_bytes())
    change(envelope["manifest"])
    canonical = rfc8785.dumps(envelope)
    manifest_file.write_bytes(canonical)
    (attempt.directory / f"{attempt.backup_id}.sig").write_bytes(
        archive.signer.sign(SIGNATURE_DOMAIN + canonical)
    )


def _timestamp(value: datetime) -> str:
    return value.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _tamper_ciphertext(archive: SignedArchive, attempt: Attempt) -> None:
    cipher = attempt.directory / f"{attempt.backup_id}.age"
    contents = bytearray(cipher.read_bytes())
    contents[len(contents) // 2] ^= 1
    cipher.write_bytes(bytes(contents))


def _tamper_manifest(archive: SignedArchive, attempt: Attempt) -> None:
    """Change a signed field without re-signing: the detached signature no longer matches."""
    manifest_file = attempt.directory / f"{attempt.backup_id}.manifest.json"
    envelope = json.loads(manifest_file.read_bytes())
    envelope["manifest"]["deleteBy"] = _timestamp(
        datetime.fromisoformat(envelope["manifest"]["deleteBy"]) + timedelta(days=1)
    )
    manifest_file.write_bytes(rfc8785.dumps(envelope))


def _wrong_signer_key(archive: SignedArchive, attempt: Attempt) -> None:
    """The archive's key ID is registered, but independently trusted with another key."""
    trust = dict(archive.registry)
    trust["signers"] = [
        {
            **archive.registry["signers"][0],
            "publicKey": base64.b64encode(
                Ed25519PrivateKey.generate().public_key().public_bytes_raw()
            ).decode(),
        }
    ]
    attempt.registry.unlink()
    write_private(attempt.registry, json.dumps(trust))


def _unregistered_signer(archive: SignedArchive, attempt: Attempt) -> None:
    """The independent registry does not contain the archive's signing key at all."""
    trust = dict(archive.registry)
    trust["signers"] = [{**archive.registry["signers"][0], "keyId": "another-owner-1"}]
    attempt.registry.unlink()
    write_private(attempt.registry, json.dumps(trust))


def _expired(archive: SignedArchive, attempt: Attempt) -> None:
    now = datetime.now(UTC)

    def change(manifest: dict[str, Any]) -> None:
        manifest["createdAt"] = _timestamp(now - timedelta(hours=2))
        manifest["deleteBy"] = _timestamp(now - timedelta(hours=1))

    _resign(archive, attempt, change)


def _incompatible_schema(archive: SignedArchive, attempt: Attempt) -> None:
    def change(manifest: dict[str, Any]) -> None:
        manifest["schemaRevision"] = "9999_unsupported_future_catalogue"

    _resign(archive, attempt, change)


def _assert_target_fresh(archive: SignedArchive) -> None:
    """A rejected archive committed nothing: no quarantine schema exists in the target."""
    engine = create_pool(
        archive.target.operator_settings().model_copy(update={"name": archive.reader.name}),
        1,
        control=False,
    )
    try:
        with engine.begin() as connection:
            assert (
                connection.execute(text("SELECT to_regnamespace('quarantine')")).scalar_one()
                is None
            )
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("alteration", "exit_code", "fault"),
    [
        # Authenticated decryption fails mid-stream before the whole-file digest.
        (_tamper_ciphertext, 2, "restore_decryption_failed"),
        (_tamper_manifest, 3, "invalid_backup_signature"),
        (_wrong_signer_key, 3, "invalid_backup_signature"),
        (_unregistered_signer, 3, "untrusted_backup_signer"),
        (_expired, 6, "backup_expired"),
        (_incompatible_schema, 2, "restore_schema_incompatible"),
    ],
    ids=[
        "tampered_ciphertext",
        "tampered_manifest",
        "wrong_signer_key",
        "unregistered_signer",
        "expired",
        "incompatible_schema",
    ],
)
def test_restore_rejects_untrusted_or_unusable_archive_without_committing(
    archive: SignedArchive,
    tmp_path: Path,
    alteration: Callable[[SignedArchive, Attempt], None],
    exit_code: int,
    fault: str,
) -> None:
    """Each single alteration is denied with a fixed code before any SQL commits."""
    attempt = _prepare(archive, tmp_path)
    alteration(archive, attempt)
    result = _restore(attempt)
    assert (result.returncode, result.stdout) == (exit_code, ""), result.stderr
    assert result.stderr == f"Backup operation failed: {fault}.\n"
    _assert_target_fresh(archive)
    # The published marker is an intent only; without committed metadata status
    # fails closed rather than reporting a quarantined or rolled-back restore.
    assert attempt.marker.exists()
    status = _cli("restore-status", "--config", str(attempt.config))
    assert status.returncode != 0 and status.stdout == ""
    # The same target slot cannot be silently reused to retry with this marker.
    retry = _restore(attempt)
    assert retry.returncode != 0 and retry.stderr == (
        "Backup operation failed: restore_target_exists.\n"
    )


def test_restore_rejects_archive_for_another_configured_authority(
    archive: SignedArchive, tmp_path: Path
) -> None:
    """The protected profile, not the archive, names whose backup is acceptable."""
    attempt = _prepare(archive, tmp_path, authority_id=str(uuid4()))
    result = _restore(attempt)
    assert (result.returncode, result.stdout) == (3, ""), result.stderr
    assert result.stderr == "Backup operation failed: backup_authority_mismatch.\n"
    _assert_target_fresh(archive)


def test_restore_rejects_signer_registry_held_inside_archive_storage(
    archive: SignedArchive, tmp_path: Path
) -> None:
    """Trust kept with the archive is not independent; no restore attempt is started."""
    attempt = _prepare(archive, tmp_path)
    inside = attempt.directory / "backup-trust.json"
    write_private(inside, json.dumps(archive.registry))
    _write_profile(archive, attempt, registry=inside)
    result = _restore(attempt)
    assert (result.returncode, result.stdout) == (2, ""), result.stderr
    assert result.stderr == "Backup operation failed: invalid_restore_configuration.\n"
    assert not attempt.marker.exists()
    _assert_target_fresh(archive)


def test_unaltered_archive_restores_into_quarantine_after_all_rejections(
    archive: SignedArchive, tmp_path: Path
) -> None:
    """The same target was left fresh by every denial and one racing pristine copy imports.

    This must stay the last test in the module: a committed import occupies the target.
    """
    # Two operators race separate restores, each with its own marker, into the
    # same fresh target. Exactly one import commits; the other is refused and
    # its own marker never reports the winner's restore as its own.
    (tmp_path / "first").mkdir(mode=0o700)
    (tmp_path / "second").mkdir(mode=0o700)
    attempts = [_prepare(archive, tmp_path / name) for name in ("first", "second")]
    processes = [
        subprocess.Popen(
            [
                sys.executable,
                "-m",
                "mycelial",
                "backup",
                "restore",
                "--quarantine",
                "--config",
                str(candidate.config),
                "--backup-id",
                str(candidate.backup_id),
            ],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        for candidate in attempts
    ]
    outcomes = [process.communicate(timeout=120) for process in processes]
    codes = [process.returncode for process in processes]
    assert sorted(code == 0 for code in codes) == [False, True], outcomes
    winner = codes.index(0)
    attempt, loser = attempts[winner], attempts[1 - winner]
    loser_stdout, loser_stderr = outcomes[1 - winner]
    # The loser is refused by catalogue uniqueness while the winner's transaction is
    # open, or by the fresh-target check after it commits; both are definite denials.
    assert loser_stdout == ""
    assert loser_stderr in {
        "Backup operation failed: restore_quarantine_failed.\n",
        "Backup operation failed: restore_target_not_empty.\n",
    }
    loser_status = _cli("restore-status", "--config", str(loser.config))
    assert loser_status.returncode != 0 and loser_status.stdout == ""
    report = json.loads(outcomes[winner][0])
    assert report["state"] == "quarantined"
    assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
    status = _cli("restore-status", "--config", str(attempt.config))
    assert status.returncode == 0 and json.loads(status.stdout) == report
    assert report["payloadsUnavailable"] is True
    assert set(report["missingEvidenceScopes"]) == {
        "deletion",
        "revocation",
        "fencing",
        "accounting",
        "action",
        "child",
        "session",
        "delivery",
    }
    # Quarantine is not an ordinary service database: it has no control or payload
    # schema, so the service's own startup schema gate refuses it and no service
    # writer, dispatcher or worker launcher can run against the restored target.
    engine = create_pool(archive.writer, 1, control=False)
    try:
        with engine.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT nspname FROM pg_namespace WHERE nspname IN ('control','payload')")
                ).all()
                == []
            )
        with pytest.raises(DBAPIError) as refused, engine.begin() as connection:
            require_schema(connection, runtime=True)
        assert getattr(refused.value.orig, "sqlstate", None) == "42P01"
    finally:
        engine.dispose()
