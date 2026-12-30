"""Provision a genuine encrypted archive and a separate passive quarantine target."""

from __future__ import annotations

import base64
import json
import os
import secrets
import subprocess
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy import text

from mycelial.services.backup_creation import create_backup
from mycelial.services.backup_settings import BackupSettings
from mycelial.services.control_exports import StreamingSnapshot
from mycelial.services.database import create_pool
from mycelial.services.network_backup_source import NetworkBackupSource
from mycelial.services.operator import provision_database
from mycelial.services.restore_quarantine import RestoreSettings, restore_backup
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.identity_fixture import write_private
from tools.restore_drill_fixture import RestoreDrillDatabase


@dataclass(frozen=True)
class SnapshotArchive:
    """Keep synthetic backup keys outside the target-only inspection profile."""

    settings: BackupSettings
    backup_id: UUID
    age: Path
    identity: Path


def create_snapshot_archive(
    settings: ServiceSettings,
    exporter: DatabaseSettings,
    directory: Path,
    *,
    network_profile: Path | None = None,
    journal_profile: Path | None = None,
    definitions: bool = False,
) -> SnapshotArchive:
    """Export and encrypt actual source control through the normal operator SDK."""
    directory.mkdir(mode=0o700)
    age = Path(os.environ["MYCELIAL_AGE_BINARY"])
    identity = directory / "owner.identity"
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
    key = directory / "owner.key"
    write_private(key, base64.b64encode(signer.private_bytes_raw()).decode())
    registry = directory / "trust.json"
    write_private(
        registry,
        json.dumps(
            {
                "version": 1,
                "signers": [
                    {
                        "keyId": "snapshot-owner-1",
                        "authorityRef": {"kind": settings.kind, "id": settings.instance_id},
                        "publicKey": base64.b64encode(
                            signer.public_key().public_bytes_raw()
                        ).decode(),
                    }
                ],
            }
        ),
    )
    pool = directory / "archives"
    pool.mkdir(mode=0o700)
    bodies = definitions or network_profile is not None or journal_profile is not None
    backup = BackupSettings(
        version=1,
        directory=str(pool),
        authority_kind=settings.kind,
        authority_id=settings.instance_id,
        trusted_signers_file=str(registry),
        configuration_database=exporter if bodies else None,
        configuration_retention_seconds=(
            settings.configuration_retention_seconds if bodies else None
        ),
        network_backup_profile=str(network_profile) if network_profile is not None else None,
        recovery_journal_profile=str(journal_profile) if journal_profile is not None else None,
    )
    lock = directory / "uv.lock"
    write_private(lock, Path("uv.lock").read_bytes())
    with ExitStack() as stack:
        network = (
            stack.enter_context(NetworkBackupSource(exporter, profile_file=network_profile))
            if network_profile is not None
            else None
        )
        snapshot = stack.enter_context(
            StreamingSnapshot(
                exporter,
                configuration_seconds=settings.configuration_retention_seconds,
                lock_file=lock,
                network_source=network,
                recovery_journal_profile=journal_profile,
            )
        )
        created = create_backup(
            snapshot,
            backup,
            age_binary=age,
            recipients=(recipient,),
            signing_key_file=key,
            signing_key_id="snapshot-owner-1",
        )
    return SnapshotArchive(backup, UUID(created["backupId"]), age, identity)


def restore_snapshot_target(
    target: RestoreDrillDatabase, archive: SnapshotArchive, root: Path
) -> RestoreSettings:
    """Create unrelated TLS target storage and import the real authenticated archive."""
    root.mkdir(mode=0o700)
    reader_password, writer_password, ca = (
        root / "reader.password",
        root / "writer.password",
        root / "target.crt",
    )
    write_private(reader_password, secrets.token_urlsafe(32))
    write_private(writer_password, secrets.token_urlsafe(32))
    operator = target.operator_settings()
    write_private(ca, Path(operator.ca_file).read_bytes())
    suffix = uuid4().hex[:12]
    reader = operator.model_copy(
        update={
            "name": "snapshot_" + suffix,
            "role": "reader_" + suffix,
            "password_file": str(reader_password),
            "ca_file": str(ca),
        }
    )
    writer = reader.model_copy(
        update={"role": "writer_" + suffix, "password_file": str(writer_password)}
    )
    provision_database(operator, reader, writer)
    settings = RestoreSettings(
        version=1,
        mode="quarantine",
        backup=archive.settings,
        age_binary=str(archive.age),
        identity_file=str(archive.identity),
        writer_database=writer,
        reader_database=reader,
        target_marker_file=str(root / "marker.json"),
    )
    restore_backup(settings, archive.backup_id)
    return settings


@contextmanager
def fail_projection_commit(settings: RestoreSettings) -> Iterator[None]:
    """Fail the actual PostgreSQL commit after tentative projection rows are written."""
    engine = create_pool(settings.writer_database, 1, control=False)
    try:
        with engine.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION quarantine.fixture_projection_commit_fault() RETURNS trigger
                LANGUAGE plpgsql SET search_path=pg_catalog AS $$ BEGIN
                    RAISE EXCEPTION 'fixture_projection_commit_fault';
                END $$
            """)
            )
            connection.execute(
                text("""
                CREATE CONSTRAINT TRIGGER fixture_projection_commit_fault
                AFTER INSERT OR UPDATE ON quarantine.projection_state
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                EXECUTE FUNCTION quarantine.fixture_projection_commit_fault()
            """)
            )
        yield
    finally:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "DROP TRIGGER IF EXISTS fixture_projection_commit_fault "
                    "ON quarantine.projection_state"
                )
            )
            connection.execute(
                text("DROP FUNCTION IF EXISTS quarantine.fixture_projection_commit_fault()")
            )
        engine.dispose()
