"""Stream an authorised snapshot directly into age and publish signed ciphertext."""

from __future__ import annotations

import base64
import fcntl
import hashlib
import os
import re
import select
import stat
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from itertools import chain
from pathlib import Path
from typing import IO, Any
from uuid import UUID, uuid4

import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mycelial.services.backup_configuration import MAX_INDEX_BYTES, write_configuration_index
from mycelial.services.backup_crypto import (
    MAX_CIPHERTEXT_BYTES,
    SIGNATURE_DOMAIN,
    AuthenticatedBackup,
    inspect_backup,
)
from mycelial.services.backup_settings import (
    BackupSettings,
    trusted_backup_signers,
    validate_backup_settings,
)
from mycelial.services.contracts import validate_record
from mycelial.services.control_exports import MAX_BYTES, MAX_SECONDS, StreamingSnapshot
from mycelial.services.settings import ServiceFault, read_secret

MAX_STORAGE_BYTES = 20 * 1024**3
MAX_RECIPIENTS = 20
# age v1 X25519: 22-byte version, 98 bytes per stanza, 48-byte MAC,
# 16-byte payload nonce and a 16-byte tag per 64 KiB plaintext chunk.
# https://age-encryption.org/v1; pinned age v1.3.2 emits only requested stanzas.
MAX_ENCRYPTED_EXPORT_BYTES = (
    MAX_BYTES + 22 + MAX_RECIPIENTS * 98 + 48 + 16 + 16 * max(1, (MAX_BYTES + 65535) // 65536)
)
NEXT_BACKUP_RESERVE_BYTES = MAX_ENCRYPTED_EXPORT_BYTES + MAX_INDEX_BYTES + 1048576 + 64


class VerifiedBackupRotationFault(ServiceFault):
    """Report rotation failure while retaining the independently authenticated new copy."""

    def __init__(self, authenticated: AuthenticatedBackup) -> None:
        """Carry only immutable safe metadata, never filesystem exceptions or content."""
        super().__init__("backup_rotation_failed")
        self.authenticated = authenticated


def _storage_bytes(directory: int) -> int:
    """Count every regular object's logical bytes without following untrusted entries."""
    total = 0
    for name in os.listdir(directory):
        entry = os.stat(name, dir_fd=directory, follow_symlinks=False)
        if not stat.S_ISREG(entry.st_mode):
            raise ServiceFault("unsafe_backup_directory", 400)
        total += entry.st_size
    return total


def _open_binary(binary: Path) -> tuple[int, str]:
    """Keep the inspected executable inode open through version check and encryption."""
    if not binary.is_absolute():
        raise ServiceFault("invalid_backup_encryptor", 400)
    descriptor = os.open(binary, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid not in {0, os.getuid()}
            or stat.S_IMODE(info.st_mode) & 0o022
        ):
            raise ServiceFault("invalid_backup_encryptor", 400)
        if sys.platform == "linux":
            executable = f"/proc/self/fd/{descriptor}"
        elif sys.platform == "darwin":
            executable = f"/dev/fd/{descriptor}"
        else:
            raise ServiceFault("unsupported_backup_encryptor_platform", 400)
        result = subprocess.run(  # noqa: S603 -- inspected inode, no pathname reopening or shell.
            [executable, "--version"],
            pass_fds=(descriptor,),
            capture_output=True,
            timeout=5,
            check=False,
        )
        if result.returncode != 0 or result.stdout.strip() != b"v1.3.2":
            raise ServiceFault("unsupported_backup_encryptor", 400)
        return descriptor, executable
    except BaseException:
        os.close(descriptor)
        raise


def _write_pipe(stream: IO[bytes], chunk: bytes, deadline: float) -> None:
    """Bound blocked encryptor input without buffering plaintext into a disk spool."""
    pending = memoryview(chunk)
    while pending:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ServiceFault("backup_creation_limit")
        _, writable, _ = select.select([], [stream], [], min(remaining, 1))
        if writable:
            try:
                written = os.write(stream.fileno(), pending)
            except BlockingIOError:
                continue
            pending = pending[written:]


def _write_object(directory: int, name: str, content: bytes) -> None:
    descriptor = os.open(
        name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory
    )
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        # Opening with O_EXCL established ownership; failed opens never reach cleanup.
        try:
            os.unlink(name, dir_fd=directory)
        except FileNotFoundError:
            pass
        raise


def create_backup(
    snapshot: StreamingSnapshot,
    settings: BackupSettings,
    *,
    age_binary: Path,
    recipients: tuple[str, ...],
    signing_key_file: Path,
    signing_key_id: str,
    storage_budget_bytes: int = MAX_STORAGE_BYTES,
) -> dict[str, Any]:
    """Publish one completed, live, encrypted snapshot with detached owner authentication.

    The caller owns the open snapshot. Only ciphertext is staged on disk. The final
    signature is published last as the completion marker; failures remove this
    operation's temporary and final objects without touching any previous backup.
    Nonempty configuration indexes require independent current-retention settings.
    """
    directory = -1
    encryptor_descriptor = -1
    child: subprocess.Popen[bytes] | None = None
    temporary: list[str] = []
    published: list[str] = []
    preserve_published = False
    try:
        if (
            type(storage_budget_bytes) is not int
            or not 1 <= storage_budget_bytes <= MAX_STORAGE_BYTES
        ):
            raise ServiceFault("invalid_backup_storage_budget", 400)
        validate_backup_settings(settings)
        if settings.authority_kind == "network":
            network_source = snapshot.network_source
            profile = settings.network_backup_profile
            if (
                network_source is None
                or profile is None
                or network_source.profile_file != Path(profile).resolve()
                or network_source.intent is None
                or snapshot.header.get("backupId") != network_source.intent.backupId
            ):
                raise ServiceFault("backup_network_identity_mismatch")
        if (
            type(recipients) is not tuple
            or not 1 <= len(recipients) <= MAX_RECIPIENTS
            or any(
                not isinstance(value, str)
                or not re.fullmatch(r"age1[023456789acdefghjklmnpqrstuvwxyz]{58}", value)
                for value in recipients
            )
        ):
            raise ServiceFault("invalid_backup_recipient", 400)
        if not signing_key_file.is_absolute() or signing_key_file.resolve().is_relative_to(
            Path(settings.directory).resolve()
        ):
            raise ServiceFault("invalid_backup_signing_custody", 400)
        private_key = Ed25519PrivateKey.from_private_bytes(
            base64.b64decode(read_secret(signing_key_file), validate=True)
        )
        if not any(
            signer.key_id == signing_key_id
            and signer.authority_kind == settings.authority_kind
            and signer.authority_id == settings.authority_id
            and signer.public_key == private_key.public_key().public_bytes_raw()
            for signer in trusted_backup_signers(settings)
        ):
            raise ServiceFault("untrusted_backup_signer", 403)
        header = snapshot.header
        bindings = snapshot.iter_configuration_bindings()
        first_binding = next(bindings, None)
        if first_binding is not None and settings.configuration_database is None:
            raise ServiceFault("backup_configuration_unavailable")
        if header["authorityRef"] != {"kind": settings.authority_kind, "id": settings.authority_id}:
            raise ServiceFault("backup_authority_mismatch", 403)
        created = datetime.fromisoformat(header["createdAt"])
        expires = datetime.fromisoformat(header["deleteBy"])
        if created > datetime.now(UTC) or not created < expires <= created + timedelta(days=7):
            raise ServiceFault("invalid_backup_lifetime", 400)
        encryptor_descriptor, executable = _open_binary(age_binary)
        directory = os.open(settings.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(directory)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise ServiceFault("unsafe_backup_directory", 400)
        try:
            # Anchor both custody inspection and publication to the same locked directory.
            fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ServiceFault("backup_operation_in_progress", 409) from None
        if _storage_bytes(directory) + NEXT_BACKUP_RESERVE_BYTES > storage_budget_bytes:
            raise ServiceFault("backup_storage_budget_exceeded")
        backup_id = UUID(header["backupId"]) if "backupId" in header else uuid4()
        if backup_id.version != 4:
            raise ServiceFault("backup_intent_unavailable")
        cipher_name = f".{backup_id}.age.part"
        descriptor = os.open(
            cipher_name,
            os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory,
        )
        temporary.append(cipher_name)
        with os.fdopen(descriptor, "w+b") as ciphertext:
            command = [executable, "--encrypt"]
            for recipient in recipients:
                command.extend(["--recipient", recipient])
            child = subprocess.Popen(  # noqa: S603 -- protected age, validated public recipients.
                command,
                stdin=subprocess.PIPE,
                stdout=ciphertext,
                stderr=subprocess.DEVNULL,
                pass_fds=(encryptor_descriptor,),
            )
            if child.stdin is None:
                raise ServiceFault("backup_encryption_failed")
            os.set_blocking(child.stdin.fileno(), False)
            deadline = time.monotonic() + MAX_SECONDS
            digest = hashlib.sha256()
            size = 0
            for chunk in snapshot.iter_chunks():
                size += len(chunk)
                if size > MAX_BYTES:
                    raise ServiceFault("backup_creation_limit")
                digest.update(chunk)
                _write_pipe(child.stdin, chunk, deadline)
            child.stdin.close()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ServiceFault("backup_creation_limit")
            if child.wait(timeout=remaining) != 0:
                raise ServiceFault("backup_encryption_failed")
            ciphertext.flush()
            os.fsync(ciphertext.fileno())
            if (
                not 0
                < os.fstat(ciphertext.fileno()).st_size
                <= min(MAX_CIPHERTEXT_BYTES, MAX_ENCRYPTED_EXPORT_BYTES)
            ):
                raise ServiceFault("backup_creation_limit")
            ciphertext.seek(0)
            cipher_digest = hashlib.file_digest(ciphertext, "sha256").hexdigest()
        snapshot.assert_publishable_now()
        index: dict[str, Any] | list[Any] = []
        if first_binding is not None:
            index_name = f".{backup_id}.bindings.jsonl.part"
            index = write_configuration_index(
                directory,
                index_name,
                chain((first_binding,), bindings),
                header["configurationBindingsSha256"],
            )
            temporary.append(index_name)
        manifest = {
            key: header[key]
            for key in (
                "authorityRef",
                "createdAt",
                "deleteBy",
                "schemaRevision",
                "buildVersion",
                "tableSetVersion",
            )
        }
        manifest.update(
            backupId=str(backup_id),
            controlContentSha256=digest.hexdigest(),
            ciphertextSha256=cipher_digest,
            payloadIncluded=False,
            signingKeyId=signing_key_id,
        )
        validate_record("BackupControlManifest", manifest)
        canonical = rfc8785.dumps({"manifest": manifest, "configurationBindings": index})
        if len(canonical) > 65536:
            raise ServiceFault("backup_creation_limit")
        signature = private_key.sign(SIGNATURE_DOMAIN + canonical)
        for suffix, content in (("manifest.json", canonical), ("sig", signature)):
            name = f".{backup_id}.{suffix}.part"
            _write_object(directory, name, content)
            temporary.append(name)
        # Recheck fresh source policy after encryption/signing, immediately before publication.
        snapshot.assert_publishable_now()
        if expires <= datetime.now(UTC):
            raise ServiceFault("backup_expired", 410)
        suffixes = (
            ("age", "manifest.json", "bindings.jsonl", "sig")
            if index
            else ("age", "manifest.json", "sig")
        )
        for suffix in suffixes:
            source, target = f".{backup_id}.{suffix}.part", f"{backup_id}.{suffix}"
            # Link, rather than replace: even an improbable ID collision cannot overwrite data.
            os.link(
                source, target, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False
            )
            published.append(target)
            os.unlink(source, dir_fd=directory)
            temporary.remove(source)
        os.fsync(directory)
        snapshot.assert_publishable_now()
        if expires <= datetime.now(UTC):
            raise ServiceFault("backup_expired", 410)
        # Release the one exporter connection before independent verification
        # opens its current metadata view. A consumed snapshot is single-use.
        snapshot.close()
        authenticated = inspect_backup(settings, backup_id, directory_fd=directory)
        # This verified copy must survive any later destructive rotation failure.
        preserve_published = True
        # The new object is authenticated before any older copy may be removed.
        # Retain it even if another copy has a newer capture watermark.
        from mycelial.services.backup_rotation import rotate_backups

        try:
            rotate_backups(
                settings,
                storage_budget_bytes=storage_budget_bytes,
                directory_fd=directory,
                protected_backup_ids=frozenset({backup_id}),
            )
        except ServiceFault:
            raise VerifiedBackupRotationFault(authenticated) from None
        return {
            "backupId": str(backup_id),
            "status": "created",
            "deleteBy": authenticated.delete_by_text,
        }
    except subprocess.TimeoutExpired:
        raise ServiceFault("backup_creation_limit") from None
    except OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("backup_creation_failed") from None
    finally:
        if child is not None:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
            if child.stdin is not None:
                child.stdin.close()
        if encryptor_descriptor >= 0:
            os.close(encryptor_descriptor)
        if directory >= 0:
            for name in temporary + ([] if preserve_published else published):
                try:
                    os.unlink(name, dir_fd=directory)
                except FileNotFoundError:
                    pass
            os.close(directory)
