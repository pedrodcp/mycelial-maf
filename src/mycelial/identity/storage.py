"""Keep session secrets in explicit memory-only or approved native credential storage."""

from __future__ import annotations

import fcntl
import importlib
import os
import platform
import re
import stat
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Protocol, cast

from mycelial.identity.models import IdentityDenied


class _NativeBackend(Protocol):
    priority: float

    def get_password(self, service: str, username: str) -> str | None: ...
    def set_password(self, service: str, username: str, password: str) -> None: ...
    def delete_password(self, service: str, username: str) -> None: ...


class EphemeralCredentials:
    """Opt in to process-local secrets; closing the session discards its refresh material."""

    def __init__(self) -> None:
        """Create an empty session with no filesystem or backend discovery."""
        self._value: str | None = None
        self._lock = threading.Lock()

    @contextmanager
    def locked(self) -> Iterator[None]:
        """Serialize refresh and logout across threads sharing this session."""
        with self._lock:
            yield

    def read(self) -> str | None:
        """Return protected material only inside the session's critical section."""
        return self._value

    def write(self, value: str) -> None:
        """Replace process-local refresh material."""
        self._value = value

    def delete(self) -> None:
        """Discard the process's retained secret references."""
        self._value = None


class NativeCredentials:
    """Use only Keychain/Secret Service; serialize native entry updates across processes.

    Lock files contain no secrets. Never unlink them: replacing a locked inode would
    let a stale process escape refresh/logout serialization. The directory must be
    private, owned by the current user and free of symlink/hardlink substitutions.
    """

    def __init__(self, account: str, *, lock_directory: Path | None = None) -> None:
        """Select an explicit built-in backend, ignoring plugin and keyring config."""
        if not re.fullmatch(r"[a-f0-9]{64}", account):
            raise ValueError("invalid_credential_account")
        self.account = account
        self._lock = threading.Lock()
        self._active = False
        directory = lock_directory or Path.home() / ".mycelial"
        try:
            directory.mkdir(mode=0o700, exist_ok=True)
            self._directory = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            info = os.fstat(self._directory)
            if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
                os.close(self._directory)
                raise IdentityDenied("unsafe_credential_lock_directory")
        except OSError:
            raise IdentityDenied("unsafe_credential_lock_directory") from None
        names = {"Darwin": "keyring.backends.macOS", "Linux": "keyring.backends.SecretService"}
        try:
            module = names[platform.system()]
            # Importing an explicit built-in does not enumerate entry points or
            # execute plugins named in PYTHON_KEYRING_BACKEND/keyringrc.cfg.
            self._backend = cast(_NativeBackend, importlib.import_module(module).Keyring())
            if self._backend.priority <= 0:
                raise RuntimeError
        except Exception:
            os.close(self._directory)
            raise IdentityDenied("native_credentials_unavailable_use_explicit_ephemeral") from None

    @contextmanager
    def locked(self) -> Iterator[None]:
        """Acquire a bounded cross-process lease before reading any refresh secret."""
        if not self._lock.acquire(timeout=10):
            raise IdentityDenied("credential_session_busy")
        descriptor = -1
        try:
            descriptor = os.open(
                f"{self.account}.lock",
                os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW,
                0o600,
                dir_fd=self._directory,
            )
            info = os.fstat(descriptor)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_nlink != 1
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size != 0
            ):
                raise IdentityDenied("unsafe_credential_lock_file")
            deadline = time.monotonic() + 10
            while True:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise IdentityDenied("credential_session_busy") from None
                    time.sleep(0.02)
            self._active = True
            try:
                yield
            finally:
                self._active = False
        except OSError:
            raise IdentityDenied("credential_storage_unavailable") from None
        finally:
            if descriptor >= 0:
                os.close(descriptor)
            self._lock.release()

    def _require_lease(self) -> None:
        if not self._active:
            raise IdentityDenied("credential_lease_required")

    def read(self) -> str | None:
        """Read the authoritative native item without exposing backend errors."""
        self._require_lease()
        try:
            value = self._backend.get_password("mycelial-management-v1", self.account)
            if value is not None and (not isinstance(value, str) or len(value) > 16384):
                raise ValueError
            return value
        except Exception:
            raise IdentityDenied("credential_storage_read_failed") from None

    def write(self, value: str) -> None:
        """Atomically replace the native item; never fall back to file storage."""
        self._require_lease()
        try:
            if len(value) > 16384:
                raise ValueError
            self._backend.set_password("mycelial-management-v1", self.account, value)
        except Exception:
            raise IdentityDenied("credential_storage_write_failed") from None

    def delete(self) -> None:
        """Remove retained refresh/key material, surfacing any failure."""
        self._require_lease()
        try:
            if self._backend.get_password("mycelial-management-v1", self.account) is not None:
                self._backend.delete_password("mycelial-management-v1", self.account)
        except Exception:
            raise IdentityDenied("credential_storage_delete_failed") from None

    def close(self) -> None:
        """Release the lock-directory handle without deleting the native session."""
        with self._lock:
            if self._directory >= 0:
                os.close(self._directory)
                self._directory = -1
