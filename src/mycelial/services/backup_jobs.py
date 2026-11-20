"""Run a protected local backup job with a dedicated read-only exporter."""

from __future__ import annotations

import fcntl
import json
import os
import stat
import time
import tomllib
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, Self
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from mycelial.services.backup_intents import BackupApprovalRequired, BackupIntent
from mycelial.services.backup_settings import BackupSettings, validate_backup_settings
from mycelial.services.settings import ServiceFault, _read_file


class _Attempt(BaseModel):
    """Persist finite operational metadata, never exception text or job input."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    status: Literal[
        "running", "succeeded", "failed", "interrupted", "pending_approval", "abandoned"
    ]
    startedAt: str = Field(max_length=40)
    completedAt: str | None = Field(default=None, max_length=40)
    failureCode: (
        Literal["backup_creation_failed", "backup_job_failed", "backup_rotation_failed"] | None
    ) = None

    @model_validator(mode="after")
    def valid(self) -> Self:
        for value in (self.startedAt, self.completedAt):
            if value is not None and datetime.fromisoformat(value).utcoffset() != timedelta(0):
                raise ValueError("invalid_backup_status_time")
        return self


class _Verified(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    backupId: str
    deleteBy: str = Field(max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        if str(UUID(self.backupId)) != self.backupId:
            raise ValueError("invalid_backup_status_identity")
        return self


class _JobState(BaseModel):
    """Bound the persisted document independently of the operator TOML."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1] = 1
    latestAttempt: _Attempt | None = None
    latestVerified: _Verified | None = None
    intent: BackupIntent | None = None
    pendingApprovals: int = Field(default=0, ge=0, le=65536)


def _names(settings: BackupSettings) -> tuple[str, str]:
    prefix = f"{settings.authority_kind}-{settings.authority_id}"
    return f"{prefix}.status.json", f"{prefix}.job.lock"


def _private_regular(descriptor: int) -> None:
    info = os.fstat(descriptor)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_nlink != 1
    ):
        raise ServiceFault("unsafe_backup_job_state", 400)


@contextmanager
def _directory(settings: BackupSettings) -> Iterator[int]:
    descriptor = -1
    try:
        descriptor = os.open(settings.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(descriptor)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise ServiceFault("unsafe_backup_directory", 400)
        yield descriptor
    except OSError, ValueError:
        raise ServiceFault("unsafe_backup_job_state", 400) from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _read_state(directory: int, name: str) -> _JobState:
    try:
        descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    except FileNotFoundError:
        return _JobState()
    try:
        _private_regular(descriptor)
        with os.fdopen(descriptor, "rb", closefd=False) as source:
            content = source.read(16385)
        if len(content) > 16384:
            raise ValueError
        return _JobState.model_validate(json.loads(content))
    except ValueError, ValidationError:
        raise ServiceFault("unsafe_backup_job_state", 400) from None
    finally:
        os.close(descriptor)


def _write_state(directory: int, name: str, state: _JobState) -> None:
    """Replace only this authority's document, using a private atomic completion."""
    content = state.model_dump_json().encode()
    if len(content) > 16384:
        raise ServiceFault("unsafe_backup_job_state", 400)
    try:
        existing = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    except FileNotFoundError:
        pass
    else:
        try:
            _private_regular(existing)
        finally:
            os.close(existing)
    temporary = f".{name}.{uuid4().hex}.part"
    descriptor = os.open(
        temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory
    )
    try:
        with os.fdopen(descriptor, "wb") as destination:
            destination.write(content)
            destination.flush()
            os.fsync(destination.fileno())
        os.replace(temporary, name, src_dir_fd=directory, dst_dir_fd=directory)
        os.fsync(directory)
    finally:
        try:
            os.unlink(temporary, dir_fd=directory)
        except FileNotFoundError:
            pass


@contextmanager
def _job_lock(directory: int, name: str) -> Iterator[None]:
    """Serialize one authority independently of the SDK's shared directory lock."""
    descriptor = os.open(
        name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=directory
    )
    try:
        _private_regular(descriptor)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ServiceFault("backup_operation_in_progress", 409) from None
        yield
    finally:
        os.close(descriptor)


class BackupJobSettings(BaseModel):
    """Keep signing, exporter and encryption custody outside backup objects.

    Job profiles require an explicit configuration lifetime and a dedicated
    exporter. Network jobs also require the separately scoped, owner-registered
    backup identity; publisher or runtime credentials cannot replace it.
    """

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1]
    backup: BackupSettings
    age_binary: str
    recipients: list[str] = Field(min_length=1, max_length=20)
    signing_key_file: str
    signing_key_id: str = Field(min_length=1, max_length=512)
    lock_file: str

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject ambiguous policy or archive-selected executable/key custody."""
        validate_backup_settings(self.backup)
        if (
            self.backup.authority_kind not in {"agent", "network"}
            or self.backup.configuration_database is None
            or self.backup.configuration_retention_seconds is None
            or (
                self.backup.authority_kind == "network"
                and self.backup.network_backup_profile is None
            )
        ):
            raise ValueError("invalid_backup_job_policy")
        directory = Path(self.backup.directory).resolve()
        for value in (self.age_binary, self.signing_key_file, self.lock_file):
            path = Path(value)
            if not path.is_absolute() or path.resolve().is_relative_to(directory):
                raise ValueError("invalid_backup_job_custody")
        return self


def load_backup_job(path: Path) -> BackupJobSettings:
    """Read a closed, bounded operator profile without exposing its content."""
    try:
        data = tomllib.loads(_read_file(path, 16384, private=False, integrity=True).decode())
        return BackupJobSettings.model_validate(data)
    except ValueError, UnicodeError, OSError, ValidationError:
        raise ServiceFault("invalid_backup_configuration", 400) from None


def _has_archive_fragments(directory: int, identifier: UUID) -> bool:
    """Probe only this intent's fixed names without scanning an unbounded directory."""
    for suffix in ("age", "manifest.json", "bindings.jsonl", "sig"):
        for name in (f"{identifier}.{suffix}", f".{identifier}.{suffix}.part"):
            try:
                os.stat(name, dir_fd=directory, follow_symlinks=False)
            except FileNotFoundError:
                continue
            return True
    return False


def run_backup_job(settings: BackupJobSettings) -> dict[str, Any]:
    """Create and authenticate one real encrypted control snapshot."""
    from mycelial.services.backup_creation import VerifiedBackupRotationFault, create_backup
    from mycelial.services.backup_rotation import rotate_backups
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.network_backup_source import NetworkBackupSource

    # Revalidate SDK inputs too: model_copy/model_construct can bypass validation.
    try:
        settings = BackupJobSettings.model_validate(settings.model_dump())
    except ValueError, OSError, ValidationError:
        raise ServiceFault("invalid_backup_configuration", 400) from None
    exporter = settings.backup.configuration_database
    if exporter is None:
        raise ServiceFault("invalid_backup_configuration", 400)
    state_name, lock_name = _names(settings.backup)
    with _directory(settings.backup) as directory, _job_lock(directory, lock_name):
        previous = _read_state(directory, state_name)
        started = datetime.now(UTC).isoformat()
        running = _JobState(
            latestAttempt=_Attempt(status="running", startedAt=started),
            latestVerified=previous.latestVerified,
            intent=previous.intent,
            pendingApprovals=previous.pendingApprovals,
        )
        # Persist intent before acquiring the database snapshot. A killed process
        # cannot leave its older successful attempt masquerading as the latest.
        _write_state(directory, state_name, running)
        try:
            result: dict[str, Any] | None = None
            recovered: frozenset[UUID] = frozenset()
            if settings.backup.authority_kind == "network" and previous.intent is not None:
                from mycelial.services.backup_crypto import inspect_backup

                identifier = UUID(previous.intent.backupId)
                try:
                    os.stat(f"{identifier}.sig", dir_fd=directory, follow_symlinks=False)
                except FileNotFoundError:
                    # Do not overwrite or unlink any uncertain completed/staged
                    # object. Explicit abandon releases only the journal identity.
                    if _has_archive_fragments(directory, identifier):
                        raise ServiceFault("backup_intent_incomplete", 409) from None
                else:
                    profile = settings.backup.network_backup_profile
                    seconds = settings.backup.configuration_retention_seconds
                    if profile is None or seconds is None:
                        raise ServiceFault("invalid_backup_configuration", 400)
                    with NetworkBackupSource(
                        exporter,
                        profile_file=Path(profile),
                        intent=previous.intent,
                        recovery_journal_profile=(
                            Path(settings.backup.recovery_journal_profile)
                            if settings.backup.recovery_journal_profile is not None
                            else None
                        ),
                    ) as recovery_source:
                        recovery_source.validate_intent_identity(configuration_seconds=seconds)
                    authenticated = inspect_backup(
                        settings.backup, identifier, directory_fd=directory
                    )
                    result = {
                        "backupId": str(identifier),
                        "status": "created",
                        "deleteBy": authenticated.delete_by_text,
                    }
                    recovered = frozenset({identifier})
            # Authenticate/prune before the snapshot consumes the exporter's one connection.
            try:
                fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ServiceFault("backup_operation_in_progress", 409) from None
            try:
                rotate_backups(
                    settings.backup, directory_fd=directory, protected_backup_ids=recovered
                )
            finally:
                # A duplicated directory FD shares this lock; release it before
                # creation obtains its independently opened directory descriptor.
                fcntl.flock(directory, fcntl.LOCK_UN)
            with ExitStack() as resources:
                network_source = None
                if result is None and settings.backup.authority_kind == "network":
                    profile = settings.backup.network_backup_profile
                    if profile is None:
                        raise ServiceFault("invalid_backup_configuration", 400)
                    network_source = resources.enter_context(
                        NetworkBackupSource(
                            exporter,
                            profile_file=Path(profile),
                            intent=previous.intent,
                            recovery_journal_profile=(
                                Path(settings.backup.recovery_journal_profile)
                                if settings.backup.recovery_journal_profile is not None
                                else None
                            ),
                        )
                    )
                    seconds = settings.backup.configuration_retention_seconds
                    if seconds is None:
                        raise ServiceFault("configuration_retention_unconfigured")
                    intent = network_source.plan(configuration_seconds=seconds)
                    running = running.model_copy(update={"intent": intent, "pendingApprovals": 0})
                    # The stable archive/copy identifiers survive process death
                    # before the first remote request can propose owner consent.
                    _write_state(directory, state_name, running)
                if result is None:
                    snapshot = resources.enter_context(
                        StreamingSnapshot(
                            exporter,
                            configuration_seconds=settings.backup.configuration_retention_seconds,
                            lock_file=Path(settings.lock_file),
                            network_source=network_source,
                            recovery_journal_profile=(
                                Path(settings.backup.recovery_journal_profile)
                                if settings.backup.recovery_journal_profile is not None
                                else None
                            ),
                        )
                    )
                    result = create_backup(
                        snapshot,
                        settings.backup,
                        age_binary=Path(settings.age_binary),
                        recipients=tuple(settings.recipients),
                        signing_key_file=Path(settings.signing_key_file),
                        signing_key_id=settings.signing_key_id,
                    )
            finished = _JobState(
                latestAttempt=_Attempt(
                    status="succeeded", startedAt=started, completedAt=datetime.now(UTC).isoformat()
                ),
                latestVerified=_Verified(backupId=result["backupId"], deleteBy=result["deleteBy"]),
            )
            _write_state(directory, state_name, finished)
            return result
        except BackupApprovalRequired as error:
            _write_state(
                directory,
                state_name,
                _JobState(
                    latestAttempt=_Attempt(
                        status="pending_approval",
                        startedAt=started,
                        completedAt=datetime.now(UTC).isoformat(),
                    ),
                    latestVerified=previous.latestVerified,
                    intent=error.intent,
                    pendingApprovals=error.pending,
                ),
            )
            raise
        except Exception as error:
            code: Literal["backup_creation_failed", "backup_job_failed", "backup_rotation_failed"]
            verified = previous.latestVerified
            if isinstance(error, VerifiedBackupRotationFault):
                code = "backup_rotation_failed"
                verified = _Verified(
                    backupId=str(error.authenticated.backup_id),
                    deleteBy=error.authenticated.delete_by_text,
                )
            elif isinstance(error, ServiceFault) and error.code == "backup_rotation_failed":
                code = "backup_rotation_failed"
            elif isinstance(error, ServiceFault) and error.code == "backup_creation_failed":
                code = "backup_creation_failed"
            else:
                code = "backup_job_failed"
            _write_state(
                directory,
                state_name,
                _JobState(
                    latestAttempt=_Attempt(
                        status="failed",
                        startedAt=started,
                        completedAt=datetime.now(UTC).isoformat(),
                        failureCode=code,
                    ),
                    latestVerified=verified,
                    intent=running.intent,
                    pendingApprovals=running.pendingApprovals,
                ),
            )
            if isinstance(error, ServiceFault):
                raise
            raise ServiceFault("backup_job_failed") from None


def backup_job_status(settings: BackupJobSettings) -> dict[str, Any]:
    """Report operational freshness without asserting reference-host qualification.

    The status file supplies only the last attempt and a candidate object identity.
    Freshness comes from the authenticated snapshot capture watermark, never an
    unsigned completion time. Failed, unfinished and unverifiable jobs fail RPO.
    """
    from mycelial.services.backup_crypto import inspect_backup

    try:
        settings = BackupJobSettings.model_validate(settings.model_dump())
    except ValueError, OSError, ValidationError:
        raise ServiceFault("invalid_backup_configuration", 400) from None
    state_name, lock_name = _names(settings.backup)
    with _directory(settings.backup) as directory:
        state = _read_state(directory, state_name)
        attempt = state.latestAttempt
        if attempt is not None and attempt.status == "running":
            try:
                with _job_lock(directory, lock_name):
                    # Re-read after locking: a job could have finished while the
                    # status process was opening its previous atomic document.
                    state = _read_state(directory, state_name)
                    attempt = state.latestAttempt
                    if attempt is not None and attempt.status == "running":
                        attempt = attempt.model_copy(update={"status": "interrupted"})
            except ServiceFault as error:
                if error.code != "backup_operation_in_progress":
                    raise
        latest = None
        rpo_met = False
        if state.latestVerified is not None:
            try:
                authenticated = inspect_backup(settings.backup, UUID(state.latestVerified.backupId))
                latest = {
                    "backupId": str(authenticated.backup_id),
                    "deleteBy": authenticated.delete_by_text,
                }
                now = datetime.now(UTC)
                rpo_met = (
                    attempt is not None
                    and attempt.status == "succeeded"
                    and authenticated.created_at <= now
                    and now - authenticated.created_at <= timedelta(hours=1)
                    and now < authenticated.delete_by
                )
            except ServiceFault:
                # Authentication failure is a visible unavailable current copy;
                # raw failure details and configuration bindings stay private.
                pass
        result = {
            "version": 1,
            "authorityRef": {
                "kind": settings.backup.authority_kind,
                "id": settings.backup.authority_id,
            },
            "latestAttempt": attempt.model_dump() if attempt is not None else None,
            "latestVerified": latest,
            "rpoMet": rpo_met,
        }
        if (
            settings.backup.authority_kind == "network"
            and state.intent is not None
            and attempt is not None
            and attempt.status == "pending_approval"
        ):
            result["pendingBackup"] = {
                "backupId": state.intent.backupId,
                "pendingApprovals": state.pendingApprovals,
            }
        return result


def abandon_backup_job(settings: BackupJobSettings, backup_id: UUID) -> dict[str, str]:
    """Explicitly abandon only the matching journal intent, retaining every archive byte."""
    try:
        settings = BackupJobSettings.model_validate(settings.model_dump())
    except ValueError, OSError, ValidationError:
        raise ServiceFault("invalid_backup_configuration", 400) from None
    state_name, lock_name = _names(settings.backup)
    with _directory(settings.backup) as directory, _job_lock(directory, lock_name):
        state = _read_state(directory, state_name)
        if state.intent is None or state.intent.backupId != str(backup_id):
            raise ServiceFault("backup_intent_mismatch", 409)
        now = datetime.now(UTC).isoformat()
        _write_state(
            directory,
            state_name,
            _JobState(
                latestAttempt=_Attempt(status="abandoned", startedAt=now, completedAt=now),
                latestVerified=state.latestVerified,
            ),
        )
    return {"backupId": str(backup_id), "status": "abandoned"}


def _registered_jobs(profiles_dir: Path) -> list[BackupJobSettings]:
    """Validate a bounded registration set completely before creating any backup."""
    directory = -1
    try:
        directory = os.open(profiles_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(directory)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise ValueError
        names: list[str] = []
        with os.scandir(directory) as entries:
            for entry in entries:
                if len(names) >= 128 or not entry.name.endswith(".toml"):
                    raise ValueError
                names.append(entry.name)
        if not names:
            raise ValueError
        jobs: list[BackupJobSettings] = []
        authorities: set[tuple[str, str]] = set()
        pool: Path | None = None
        for name in sorted(names):
            descriptor = os.open(
                name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
            )
            try:
                _private_regular(descriptor)
                with os.fdopen(descriptor, "rb", closefd=False) as source:
                    content = source.read(16385)
                if len(content) > 16384:
                    raise ValueError
                job = BackupJobSettings.model_validate(tomllib.loads(content.decode()))
            finally:
                os.close(descriptor)
            identity = (job.backup.authority_kind, job.backup.authority_id)
            current_pool = Path(job.backup.directory).resolve()
            if identity in authorities or (pool is not None and pool != current_pool):
                raise ValueError
            authorities.add(identity)
            pool = current_pool
            jobs.append(job)
        return jobs
    except ValueError, OSError, UnicodeError, ValidationError:
        raise ServiceFault("invalid_backup_configuration", 400) from None
    finally:
        if directory >= 0:
            os.close(directory)


def run_backup_round(profiles_dir: Path) -> dict[str, Any]:
    """Run one sequential host round over explicitly registered authorities.

    Registration is validated before any work; each job retains independent
    durable attempt status. The deployment service's 3500-second timeout bounds
    the whole process tree, including an in-flight job. This loop also refuses
    to start further jobs after that deadline; it promises no completion rate.
    """
    deadline = time.monotonic() + 3500
    jobs = _registered_jobs(profiles_dir)
    succeeded = 0
    with _directory(jobs[0].backup) as directory, _job_lock(directory, ".host-backup-round.lock"):
        for job in jobs:
            if time.monotonic() >= deadline:
                raise ServiceFault("backup_round_limit")
            try:
                run_backup_job(job)
                succeeded += 1
            except ServiceFault:
                # Each admitted job persists its own finite outcome. Continue
                # independent authorities without disclosing their configuration.
                continue
    failed = len(jobs) - succeeded
    return {
        "status": "succeeded" if failed == 0 else "failed",
        "attempted": len(jobs),
        "succeeded": succeeded,
        "failed": failed,
    }
