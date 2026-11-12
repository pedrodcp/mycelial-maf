"""Exercise shared encrypted backup pool admission through the public operator SDK."""

from __future__ import annotations

import os
import platform
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from tests.integration.test_backup_creation_postgres import creation_inputs
from tests.integration.test_policy_postgres import environment

__all__ = ["creation_inputs", "environment"]
pytestmark = pytest.mark.skipif(
    os.environ.get("MYCELIAL_BACKUP_CREATION_INTEGRATION") != "1" or platform.system() != "Linux",
    reason="requires installed PostgreSQL exporter and explicitly provisioned maintained age",
)


def test_shared_pool_counts_opaque_bytes_and_preserves_latest_authenticated_backup(
    creation_inputs: dict[str, Any],
) -> None:
    """Opaque regular objects consume the host pool without becoming rotation candidates."""
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.settings import ServiceFault

    values = creation_inputs
    budget = 4 * 1024**3
    # Independent age v1 bound: 1 GiB source, 16-byte tags per 64 KiB chunk,
    # max 20 fixed X25519 stanzas, version/MAC/nonce; plus detached metadata.
    source_bound = 1024**3
    reserve = (
        source_bound
        + 16 * (source_bound // 65536)
        + 22
        + 20 * 98
        + 48
        + 16
        + 256 * 1024**2
        + 1024**2
        + 64
    )

    def create() -> dict[str, Any]:
        with StreamingSnapshot(
            values["exporter"],
            configuration_seconds=values["environment"].settings.configuration_retention_seconds,
            lock_file=values["lock_file"],
        ) as snapshot:
            return create_backup(
                snapshot,
                values["settings"],
                age_binary=values["age"],
                recipients=(values["recipient"],),
                signing_key_file=values["signing_key"],
                signing_key_id="creation-owner-2026",
                storage_budget_bytes=budget,
            )

    first = create()
    directory: Path = values["directory"]
    original = {path.name: path.read_bytes() for path in directory.iterdir()}
    opaque = directory / "opaque-foreign-object"
    with opaque.open("xb") as stream:
        # Sparse logical size exercises accounting without allocating gigabytes of disk.
        stream.truncate(budget - reserve + 1)
    opaque.chmod(0o600)
    size = opaque.stat().st_size
    with pytest.raises(ServiceFault, match="^backup_storage_budget_exceeded$"):
        create()
    assert opaque.stat().st_size == size
    assert {path.name for path in directory.iterdir()} == set(original) | {opaque.name}
    assert all((directory / name).read_bytes() == content for name, content in original.items())
    assert verify_backup(values["settings"], UUID(first["backupId"]))["status"] == "authenticated"


def test_operator_rotates_authenticated_older_copy_preserving_latest_and_opaque_pool_bytes(
    creation_inputs: dict[str, Any],
) -> None:
    """Only an authenticated older copy may fund room for the next bounded export."""
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.backup_rotation import rotate_backups
    from mycelial.services.control_exports import StreamingSnapshot

    values = creation_inputs
    budget = 4 * 1024**3
    source_bound = 1024**3
    reserve = (
        source_bound
        + 16 * (source_bound // 65536)
        + 22
        + 20 * 98
        + 48
        + 16
        + 256 * 1024**2
        + 1024**2
        + 64
    )

    def create() -> dict[str, Any]:
        with StreamingSnapshot(
            values["exporter"],
            configuration_seconds=values["environment"].settings.configuration_retention_seconds,
            lock_file=values["lock_file"],
        ) as snapshot:
            return create_backup(
                snapshot,
                values["settings"],
                age_binary=values["age"],
                recipients=(values["recipient"],),
                signing_key_file=values["signing_key"],
                signing_key_id="creation-owner-2026",
                storage_budget_bytes=budget,
            )

    first = create()
    latest = create()
    directory: Path = values["directory"]
    latest_objects = {
        path.name: path.read_bytes()
        for path in directory.iterdir()
        if path.name.startswith(latest["backupId"] + ".")
    }
    latest_bytes = sum(len(content) for content in latest_objects.values())
    opaque = directory / "unverified-foreign-pool-object"
    with opaque.open("xb") as stream:
        stream.truncate(budget - reserve - latest_bytes)
    opaque.chmod(0o600)
    opaque_size = opaque.stat().st_size
    result = rotate_backups(values["settings"], storage_budget_bytes=budget)
    assert result["removedBackups"] == 1
    assert {path.name for path in directory.iterdir()} == set(latest_objects) | {opaque.name}
    assert not any(directory.glob(first["backupId"] + ".*"))
    assert all(
        (directory / name).read_bytes() == content for name, content in latest_objects.items()
    )
    assert opaque.stat().st_size == opaque_size
    assert sum(path.stat().st_size for path in directory.iterdir()) + reserve <= budget
    assert verify_backup(values["settings"], UUID(latest["backupId"]))["status"] == "authenticated"


def test_backup_job_rotates_around_creation_and_keeps_room_for_next_export(
    creation_inputs: dict[str, Any],
) -> None:
    """A pressured host pool replaces older copies through the actual scheduled job seam."""
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.backup_jobs import BackupJobSettings, backup_job_status, run_backup_job

    values = creation_inputs
    settings = values["settings"].model_copy(
        update={
            "configuration_database": values["exporter"],
            "configuration_retention_seconds": values[
                "environment"
            ].settings.configuration_retention_seconds,
        }
    )
    job = BackupJobSettings(
        version=1,
        backup=settings,
        age_binary=str(values["age"]),
        recipients=[values["recipient"]],
        signing_key_file=str(values["signing_key"]),
        signing_key_id="creation-owner-2026",
        lock_file=str(values["lock_file"]),
    )
    first = run_backup_job(job)
    previous = run_backup_job(job)
    directory: Path = values["directory"]
    latest_size = sum(
        path.stat().st_size
        for path in directory.iterdir()
        if path.name.startswith(previous["backupId"] + ".")
    )
    state_size = sum(
        path.stat().st_size
        for path in directory.iterdir()
        if path.name.endswith((".status.json", ".job.lock"))
    )
    source_bound = 1024**3
    reserve = (
        source_bound
        + 16 * (source_bound // 65536)
        + 22
        + 20 * 98
        + 48
        + 16
        + 256 * 1024**2
        + 1024**2
        + 64
    )
    opaque = directory / "foreign-opaque-host-pool-object"
    with opaque.open("xb") as stream:
        # Leave bounded slack for the finite job-status update and capture timestamp encoding.
        stream.truncate(20 * 1024**3 - reserve - latest_size - state_size - 512)
    opaque.chmod(0o600)
    opaque_size = opaque.stat().st_size
    created = run_backup_job(job)
    assert created["backupId"] not in {first["backupId"], previous["backupId"]}
    assert verify_backup(settings, UUID(created["backupId"]))["status"] == "authenticated"
    assert not any(directory.glob(first["backupId"] + ".*"))
    assert not any(directory.glob(previous["backupId"] + ".*"))
    assert opaque.stat().st_size == opaque_size
    assert sum(path.stat().st_size for path in directory.iterdir()) + reserve <= 20 * 1024**3
    status = backup_job_status(job)
    assert status["latestAttempt"]["status"] == "succeeded"
    assert status["latestVerified"]["backupId"] == created["backupId"]


def test_rotation_io_failure_preserves_new_verified_copy_and_reports_failed_job(
    creation_inputs: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A real OS deletion fault cannot roll back the sole remaining authenticated copy."""
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.backup_jobs import BackupJobSettings, backup_job_status, run_backup_job
    from mycelial.services.settings import ServiceFault

    values = creation_inputs
    settings = values["settings"].model_copy(
        update={
            "configuration_database": values["exporter"],
            "configuration_retention_seconds": values[
                "environment"
            ].settings.configuration_retention_seconds,
        }
    )
    job = BackupJobSettings(
        version=1,
        backup=settings,
        age_binary=str(values["age"]),
        recipients=[values["recipient"]],
        signing_key_file=str(values["signing_key"]),
        signing_key_id="creation-owner-2026",
        lock_file=str(values["lock_file"]),
    )
    first = run_backup_job(job)
    previous = run_backup_job(job)
    directory: Path = values["directory"]
    latest_size = sum(
        path.stat().st_size
        for path in directory.iterdir()
        if path.name.startswith(previous["backupId"] + ".")
    )
    state_size = sum(
        path.stat().st_size
        for path in directory.iterdir()
        if path.name.endswith((".status.json", ".job.lock"))
    )
    source_bound = 1024**3
    reserve = (
        source_bound
        + 16 * (source_bound // 65536)
        + 22
        + 20 * 98
        + 48
        + 16
        + 256 * 1024**2
        + 1024**2
        + 64
    )
    opaque = directory / "opaque-post-verification-fault-pressure"
    with opaque.open("xb") as stream:
        stream.truncate(20 * 1024**3 - reserve - latest_size - state_size - 512)
    opaque.chmod(0o600)
    opaque_size = opaque.stat().st_size
    original_unlink = os.unlink
    observed: dict[str, Any] = {"new_id": None, "failed": False}

    def fail_older_cipher_unlink(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        *,
        dir_fd: int | None = None,
    ) -> None:
        if os.fspath(path) == previous["backupId"] + ".age" and not observed["failed"]:
            assert not (directory / (previous["backupId"] + ".sig")).exists()
            new_signatures = [
                member
                for member in directory.glob("*.sig")
                if member.stem not in {first["backupId"], previous["backupId"]}
            ]
            assert len(new_signatures) == 1
            observed.update(new_id=new_signatures[0].stem, failed=True)
            raise OSError("synthetic filesystem deletion failure")
        original_unlink(path, dir_fd=dir_fd)

    # Inject only the OS filesystem boundary; all framework orchestration/crypto stays real.
    monkeypatch.setattr(os, "unlink", fail_older_cipher_unlink)
    with pytest.raises(ServiceFault, match="^backup_rotation_failed$"):
        run_backup_job(job)
    assert observed["failed"]
    new_id = UUID(observed["new_id"])
    assert verify_backup(settings, new_id)["status"] == "authenticated"
    assert opaque.stat().st_size == opaque_size
    status = backup_job_status(job)
    assert status["latestAttempt"]["status"] == "failed"
    assert status["rpoMet"] is False
    assert status["latestVerified"]["backupId"] == str(new_id)
