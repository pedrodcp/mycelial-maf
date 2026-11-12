"""Authenticate streamed archive bytes for isolated quarantine, without content-use grants."""

from __future__ import annotations

import hashlib
import os
import re
import selectors
import stat
import subprocess
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from uuid import UUID

from cryptography.exceptions import InvalidSignature

from mycelial.services.backup_configuration import read_configuration_index
from mycelial.services.backup_creation import MAX_ENCRYPTED_EXPORT_BYTES, _open_binary
from mycelial.services.backup_crypto import _authenticate_envelope, _open_object
from mycelial.services.backup_settings import BackupSettings, validate_backup_settings
from mycelial.services.control_exports import MAX_BYTES, MAX_SECONDS
from mycelial.services.settings import ServiceFault, _read_file


@dataclass(frozen=True)
class RestoreStreamLimits:
    """Allow explicit smaller limits without raising the supported archive resource ceiling."""

    plaintext_bytes: int = MAX_BYTES
    ciphertext_bytes: int = MAX_ENCRYPTED_EXPORT_BYTES
    chunk_bytes: int = 65536
    seconds: int = MAX_SECONDS

    def __post_init__(self) -> None:
        """Reject coercion and unbounded stream profiles at the operator SDK seam."""
        for value, maximum in (
            (self.plaintext_bytes, MAX_BYTES),
            (self.ciphertext_bytes, MAX_ENCRYPTED_EXPORT_BYTES),
            (self.chunk_bytes, 1048576),
            (self.seconds, MAX_SECONDS),
        ):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ServiceFault("invalid_restore_stream_limits", 400)


@dataclass(frozen=True)
class QuarantineArchiveMetadata:
    """Describe authenticated archive identity, never permission to use its configuration."""

    backup_id: UUID
    authority_kind: str
    authority_id: str
    created_at: datetime
    delete_by: datetime
    schema_revision: str
    table_set_version: str
    build_version: str
    control_content_sha256: str
    ciphertext_sha256: str
    configuration_bindings_sha256: str
    configuration_binding_count: int


class QuarantineArchive:
    """Own a bounded decryptor whose successful exit is a prerequisite to outer SQL commit.

    The caller must keep all imported records in an enclosing uncommitted transaction.
    Plaintext chunks can precede final AEAD authentication; only successful exhaustion
    and context exit establish exact ciphertext and plaintext digests. No source DB,
    current content permission or restore activation is inferred here.
    """

    def __init__(
        self,
        settings: BackupSettings,
        backup_id: UUID,
        *,
        age_binary: Path,
        identity_file: Path,
        limits: RestoreStreamLimits | None = None,
    ) -> None:
        """Accept explicit external trust/key custody and finite resource bounds."""
        self.settings = settings
        self.backup_id = backup_id
        self.age_binary = age_binary
        self.identity_file = identity_file
        self.limits = limits or RestoreStreamLimits()
        self._metadata: QuarantineArchiveMetadata | None = None
        self._directory = -1
        self._ciphertext = -1
        self._executable = -1
        self._child: subprocess.Popen[bytes] | None = None
        self._started = 0.0
        self._streamed = False
        self._complete = False

    @property
    def metadata(self) -> QuarantineArchiveMetadata:
        """Expose immutable signed identity after entry, separate from stream completion."""
        if self._metadata is None:
            raise ServiceFault("restore_archive_not_open", 400)
        return self._metadata

    def _remaining(self) -> float:
        remaining = self._started + self.limits.seconds - time.monotonic()
        if remaining <= 0:
            raise ServiceFault("restore_stream_limit")
        if self.metadata.delete_by <= datetime.now(UTC):
            raise ServiceFault("backup_expired", 410)
        return remaining

    def __enter__(self) -> QuarantineArchive:
        """Authenticate external metadata and start the pinned maintained decryptor."""
        identity_read = identity_write = -1
        try:
            if self._started:
                raise ServiceFault("restore_archive_already_open", 400)
            self._started = time.monotonic()
            # Reconstruct the public limit object to defend SDK model/object bypasses.
            self.limits = RestoreStreamLimits(
                self.limits.plaintext_bytes,
                self.limits.ciphertext_bytes,
                self.limits.chunk_bytes,
                self.limits.seconds,
            )
            validate_backup_settings(self.settings)
            if str(UUID(str(self.backup_id))) != str(self.backup_id):
                raise ValueError
            if not self.identity_file.is_absolute() or self.identity_file.resolve().is_relative_to(
                Path(self.settings.directory).resolve()
            ):
                raise ServiceFault("invalid_restore_identity_custody", 400)
            contents = _read_file(self.identity_file, 4096, private=True).decode("ascii")
            identities = [
                line.strip()
                for line in contents.splitlines()
                if line.strip() and not line.startswith("#")
            ]
            if len(identities) != 1 or not re.fullmatch(
                r"AGE-SECRET-KEY-1[023456789ACDEFGHJKLMNPQRSTUVWXYZ]{58}", identities[0]
            ):
                raise ServiceFault("invalid_restore_identity", 400)
            identity = (identities[0] + "\n").encode("ascii")
            self._directory = os.open(
                self.settings.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            )
            info = os.fstat(self._directory)
            if info.st_uid not in {0, os.getuid()} or stat.S_IMODE(info.st_mode) & 0o022:
                raise ServiceFault("unsafe_backup_directory", 400)
            envelope = _authenticate_envelope(self.settings, self.backup_id, self._directory)
            manifest = envelope["manifest"]
            created = datetime.fromisoformat(manifest["createdAt"])
            expires = datetime.fromisoformat(manifest["deleteBy"])
            now = datetime.now(UTC)
            if created > now or not created < expires <= created + timedelta(days=7):
                raise ServiceFault("invalid_backup_lifetime", 400)
            if expires <= now:
                raise ServiceFault("backup_expired", 410)
            bindings = read_configuration_index(
                self._directory, self.backup_id, envelope["configurationBindings"]
            )
            index = envelope["configurationBindings"]
            self._metadata = QuarantineArchiveMetadata(
                backup_id=self.backup_id,
                authority_kind=self.settings.authority_kind,
                authority_id=self.settings.authority_id,
                created_at=created,
                delete_by=expires,
                schema_revision=manifest["schemaRevision"],
                table_set_version=manifest["tableSetVersion"],
                build_version=manifest["buildVersion"],
                control_content_sha256=manifest["controlContentSha256"],
                ciphertext_sha256=manifest["ciphertextSha256"],
                configuration_bindings_sha256=index["canonicalSha256"]
                if bindings
                else hashlib.sha256(b"[]").hexdigest(),
                configuration_binding_count=len(bindings),
            )
            self._remaining()
            self._ciphertext = _open_object(
                self._directory, f"{self.backup_id}.age", self.limits.ciphertext_bytes
            )
            self._executable, executable = _open_binary(self.age_binary)
            identity_read, identity_write = os.pipe()
            # The validated single identity is shorter than PIPE_BUF; no disk secret snapshot.
            if os.write(identity_write, identity) != len(identity):
                raise ServiceFault("invalid_restore_identity", 400)
            os.close(identity_write)
            identity_write = -1
            identity_path = str(Path(executable).parent / str(identity_read))
            self._child = subprocess.Popen(  # noqa: S603 -- pinned inode and anonymous identity FD.
                [executable, "--decrypt", "--identity", identity_path],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                pass_fds=(self._executable, identity_read),
            )
            return self
        except InvalidSignature:
            self.close()
            raise ServiceFault("invalid_backup_signature", 403) from None
        except OSError, ValueError, TypeError, KeyError, UnicodeError, subprocess.TimeoutExpired:
            self.close()
            raise ServiceFault("restore_archive_unavailable", 400) from None
        except BaseException:
            self.close()
            raise
        finally:
            for descriptor in (identity_read, identity_write):
                if descriptor >= 0:
                    os.close(descriptor)

    def iter_chunks(self) -> Iterator[bytes]:
        """Pump and hash exactly the ciphertext fed to age while draining bounded plaintext."""
        if self._child is None or self._streamed:
            raise ServiceFault("restore_archive_not_open", 400)
        self._streamed = True
        child = self._child
        if child.stdin is None or child.stdout is None:
            raise ServiceFault("restore_decryption_failed")
        pending = b""
        prefix = bytearray()
        sent = received = 0
        input_closed = output_closed = False
        cipher_digest, plaintext_digest = hashlib.sha256(), hashlib.sha256()
        try:
            os.set_blocking(child.stdin.fileno(), False)
            os.set_blocking(child.stdout.fileno(), False)
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdin, selectors.EVENT_WRITE, "input")
                selector.register(child.stdout, selectors.EVENT_READ, "output")
                while not (input_closed and output_closed):
                    events = selector.select(min(1, self._remaining()))
                    for key, _ in events:
                        if key.data == "input":
                            if not pending:
                                pending = os.read(self._ciphertext, self.limits.chunk_bytes)
                                if not pending:
                                    if len(prefix) != 22:
                                        raise ServiceFault("invalid_backup_ciphertext", 400)
                                    selector.unregister(child.stdin)
                                    child.stdin.close()
                                    input_closed = True
                                    continue
                            if sent + len(pending) > self.limits.ciphertext_bytes:
                                raise ServiceFault("restore_stream_limit")
                            try:
                                written = os.write(child.stdin.fileno(), pending)
                            except BlockingIOError:
                                continue
                            if len(prefix) < 22:
                                prefix.extend(pending[:written][: 22 - len(prefix)])
                                if len(prefix) == 22 and prefix != b"age-encryption.org/v1\n":
                                    raise ServiceFault("invalid_backup_ciphertext", 400)
                            cipher_digest.update(pending[:written])
                            pending = pending[written:]
                            sent += written
                            if sent > self.limits.ciphertext_bytes:
                                raise ServiceFault("restore_stream_limit")
                        else:
                            try:
                                chunk = os.read(child.stdout.fileno(), self.limits.chunk_bytes)
                            except BlockingIOError:
                                continue
                            if not chunk:
                                selector.unregister(child.stdout)
                                output_closed = True
                                continue
                            received += len(chunk)
                            if received > self.limits.plaintext_bytes:
                                raise ServiceFault("restore_stream_limit")
                            plaintext_digest.update(chunk)
                            yield chunk
            if child.wait(timeout=self._remaining()) != 0:
                raise ServiceFault("restore_decryption_failed", 400)
            if cipher_digest.hexdigest() != self.metadata.ciphertext_sha256:
                raise ServiceFault("backup_ciphertext_mismatch", 403)
            if plaintext_digest.hexdigest() != self.metadata.control_content_sha256:
                raise ServiceFault("restore_plaintext_mismatch", 403)
            self._remaining()
            self._complete = True
        except subprocess.TimeoutExpired:
            raise ServiceFault("restore_stream_limit") from None
        except OSError, ValueError:
            raise ServiceFault("restore_decryption_failed", 400) from None

    def close(self) -> None:
        """Kill/reap an incomplete child and close every held inode without plaintext files."""
        child = self._child
        self._child = None
        if child is not None:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
            for stream in (child.stdin, child.stdout):
                if stream is not None:
                    stream.close()
        for name in ("_ciphertext", "_executable", "_directory"):
            descriptor = getattr(self, name)
            if descriptor >= 0:
                os.close(descriptor)
                setattr(self, name, -1)

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Reject early consumption or expiry before the enclosing transaction can commit."""
        try:
            if exception_type is None:
                if not self._complete:
                    raise ServiceFault("restore_stream_incomplete", 400)
                self._remaining()
        finally:
            self.close()
