"""Anchor opaque private files to an operator-owned directory descriptor.

The operator provisions the directory on an encrypted private volume. This module
verifies local ownership/mode; it cannot attest encryption at rest. No received
label, URL or artifact identity becomes a filesystem path.
"""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from mycelial.services.settings import ServiceFault


@dataclass(frozen=True)
class ArtifactLimits:
    """Allow installed profiles to tighten the reference data-transfer limits."""

    object_bytes: int = 67108864
    agent_bytes: int = 1073741824
    concurrent: int = 2
    chunk_bytes: int = 65536
    idle_seconds: int = 30
    total_seconds: int = 120

    def __post_init__(self) -> None:
        """Reject unsafe or ambiguous installed bounds before admission."""
        maxima = (67108864, 1073741824, 2, 65536, 30, 120)
        values = (
            self.object_bytes,
            self.agent_bytes,
            self.concurrent,
            self.chunk_bytes,
            self.idle_seconds,
            self.total_seconds,
        )
        if any(
            type(value) is not int or not 1 <= value <= cap
            for value, cap in zip(values, maxima, strict=True)
        ):
            raise ValueError("invalid_artifact_limits")


class PrivateVolume:
    """Use generated UUID filenames, exclusive creation and no-follow regular-file checks."""

    def __init__(self, root: Path) -> None:
        """Open only an existing private directory; provisioning is an operator action."""
        self.fd = -1
        try:
            self.fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            info = os.fstat(self.fd)
            if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
                raise OSError("unsafe_volume")
        except OSError:
            self.close()
            raise ServiceFault("artifact_storage_unavailable") from None

    @staticmethod
    def _name(token: UUID, partial: bool) -> str:
        if type(token) is not UUID:
            raise ServiceFault("invalid_request", 400)
        return token.hex + (".partial" if partial else ".blob")

    def create(self, token: UUID) -> int:
        """Create an inaccessible staging file without replacing another journal object."""
        return os.open(
            self._name(token, True),
            os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=self.fd,
        )

    def open(self, token: UUID) -> int:
        """Refuse symlinks, devices, hard links and files outside the private ownership boundary."""
        descriptor = os.open(
            self._name(token, False), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.fd
        )
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            os.close(descriptor)
            raise OSError("unsafe_object")
        return descriptor

    def publish(self, token: UUID) -> None:
        """Persist the rename before the manifest transaction can acknowledge availability."""
        # token is generated once per reservation under the durable journal lock.
        os.rename(
            self._name(token, True),
            self._name(token, False),
            src_dir_fd=self.fd,
            dst_dir_fd=self.fd,
        )
        os.fsync(self.fd)

    def remove(self, token: UUID) -> None:
        """Remove both crash phases; quota is released only after durable removal."""
        for partial in (True, False):
            try:
                os.unlink(self._name(token, partial), dir_fd=self.fd)
            except FileNotFoundError:
                pass
        os.fsync(self.fd)

    def close(self) -> None:
        """Release only the anchored directory, never delete retained content on shutdown."""
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1
