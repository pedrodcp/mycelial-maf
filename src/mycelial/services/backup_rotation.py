"""Rotate only authenticated older copies within the shared encrypted host pool."""

from __future__ import annotations

import fcntl
import os
import re
import stat
from datetime import UTC, datetime
from uuid import UUID

from mycelial.services.backup_creation import MAX_STORAGE_BYTES, NEXT_BACKUP_RESERVE_BYTES
from mycelial.services.backup_crypto import AuthenticatedBackup, inspect_backup
from mycelial.services.backup_settings import BackupSettings, validate_backup_settings
from mycelial.services.settings import ServiceFault


def _objects(directory: int) -> dict[str, int]:
    """Account for opaque and foreign bytes without following filesystem links."""
    result: dict[str, int] = {}
    with os.scandir(directory) as entries:
        for entry in entries:
            if len(result) >= 100000:
                raise ServiceFault("backup_rotation_limit")
            info = entry.stat(follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode):
                raise ServiceFault("unsafe_backup_directory", 400)
            result[entry.name] = info.st_size
    return result


def _group(backup: AuthenticatedBackup) -> tuple[str, ...]:
    suffixes = (
        ("sig", "bindings.jsonl", "manifest.json", "age")
        if backup.has_configuration_index
        else ("sig", "manifest.json", "age")
    )
    return tuple(f"{backup.backup_id}.{suffix}" for suffix in suffixes)


def rotate_backups(
    settings: BackupSettings,
    *,
    storage_budget_bytes: int = MAX_STORAGE_BYTES,
    directory_fd: int | None = None,
    protected_backup_ids: frozenset[UUID] = frozenset(),
) -> dict[str, int]:
    """Leave a full next-export reserve while preserving the latest authenticated copy.

    Only complete groups authenticated for this authority may be removed. Opaque,
    foreign or currently unverifiable objects remain counted and untouched. Authenticated
    absolute-expired copies are deleted regardless of pressure, including the latest.
    Call before opening a snapshot: verification uses the exporter's bounded connection.
    An optional directory descriptor shares the caller's lock lifetime; the caller
    must release that shared lock when its enclosing operation completes.
    """
    directory = -1
    try:
        if (
            type(storage_budget_bytes) is not int
            or not 1 <= storage_budget_bytes <= MAX_STORAGE_BYTES
        ):
            raise ServiceFault("invalid_backup_storage_budget", 400)
        validate_backup_settings(settings)
        directory = (
            os.open(settings.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            if directory_fd is None
            else os.dup(directory_fd)
        )
        info = os.fstat(directory)
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) & 0o077
        ):
            raise ServiceFault("unsafe_backup_directory", 400)
        try:
            fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ServiceFault("backup_operation_in_progress", 409) from None
        objects = _objects(directory)
        used = sum(objects.values())
        candidates: list[AuthenticatedBackup] = []
        expired: list[AuthenticatedBackup] = []
        for name in objects:
            if not re.fullmatch(
                r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.sig",
                name,
            ):
                continue
            try:
                candidate = inspect_backup(
                    settings,
                    UUID(name.removesuffix(".sig")),
                    directory_fd=directory,
                    allow_expired=True,
                )
            except ServiceFault:
                # An error, including expiry, never establishes permission to delete.
                continue
            if all(member in objects for member in _group(candidate)):
                if candidate.delete_by <= datetime.now(UTC):
                    expired.append(candidate)
                else:
                    candidates.append(candidate)
        candidates.sort(key=lambda candidate: (candidate.created_at, candidate.backup_id.int))
        removed = 0
        for candidate in expired:
            current = inspect_backup(
                settings, candidate.backup_id, directory_fd=directory, allow_expired=True
            )
            if current.delete_by > datetime.now(UTC):
                continue
            for name in _group(current):
                os.unlink(name, dir_fd=directory)
            os.fsync(directory)
            removed += 1
        if expired:
            objects = _objects(directory)
            used = sum(objects.values())
        if candidates:
            latest = candidates[-1]
            removable = sum(
                objects[name]
                for candidate in candidates[:-1]
                if candidate.backup_id not in protected_backup_ids
                for name in _group(candidate)
            )
            if used - removable + NEXT_BACKUP_RESERVE_BYTES > storage_budget_bytes:
                raise ServiceFault("backup_storage_budget_exceeded")
            for candidate in candidates[:-1]:
                if used + NEXT_BACKUP_RESERVE_BYTES <= storage_budget_bytes:
                    break
                if candidate.backup_id in protected_backup_ids:
                    continue
                # Refresh both permissions immediately before removing the older group.
                inspect_backup(settings, latest.backup_id, directory_fd=directory)
                current = inspect_backup(settings, candidate.backup_id, directory_fd=directory)
                for name in _group(current):
                    # Remove the completion signature first; a partial group cannot verify.
                    os.unlink(name, dir_fd=directory)
                os.fsync(directory)
                removed += 1
                used = sum(_objects(directory).values())
        used = sum(_objects(directory).values())
        if used + NEXT_BACKUP_RESERVE_BYTES > storage_budget_bytes:
            raise ServiceFault("backup_storage_budget_exceeded")
        return {
            "removedBackups": removed,
            "usedBytes": used,
            "reservedBytes": NEXT_BACKUP_RESERVE_BYTES,
        }
    except OSError, ValueError, TypeError:
        raise ServiceFault("backup_rotation_failed") from None
    finally:
        if directory >= 0:
            os.close(directory)
