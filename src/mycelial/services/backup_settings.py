"""Load explicit owner-controlled backup verification configuration."""

from __future__ import annotations

import base64
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_body


class BackupSettings(BaseModel):
    """Bind local backup storage to an independently provisioned owner authority."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1]
    directory: str
    authority_kind: Literal["agent", "network", "identity"]
    authority_id: str
    trusted_signers_file: str


class _SignerAuthority(BaseModel):
    """Accept only the closed authority identity carried by the backup contract."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    kind: Literal["agent", "network", "identity"]
    id: str = Field(
        pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
    )


class _SignerRegistration(BaseModel):
    """Keep public-key registry parsing independent of unrelated manifest fields."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    keyId: str = Field(min_length=1, max_length=512)
    authorityRef: _SignerAuthority
    publicKey: str = Field(min_length=44, max_length=44)


@dataclass(frozen=True)
class TrustedBackupSigner:
    """Associate one public key with its independently configured authority."""

    key_id: str
    authority_kind: str
    authority_id: str
    public_key: bytes


def load_backup_settings(path: Path) -> BackupSettings:
    """Reject writable, ambiguous or archive-contained trust configuration."""
    try:
        settings = BackupSettings.model_validate(
            tomllib.loads(_read_file(path, 16384, private=False, integrity=True).decode())
        )
        validate_backup_settings(settings)
        return settings
    except ValueError, UnicodeError, OSError, ValidationError:
        raise ServiceFault("invalid_backup_configuration", 400) from None


def validate_backup_settings(settings: BackupSettings) -> None:
    """Enforce live custody at every operator entry, including direct SDK callers."""
    try:
        # Revalidate structured inputs: model_copy/model_construct do not enforce invariants.
        settings = BackupSettings.model_validate(settings.model_dump())
        if str(UUID(settings.authority_id)) != settings.authority_id:
            raise ValueError
        directory = Path(settings.directory)
        registry = Path(settings.trusted_signers_file)
        if not directory.is_absolute() or not registry.is_absolute():
            raise ValueError
        if registry.resolve().is_relative_to(directory.resolve()):
            raise ValueError
    except ValueError, OSError, TypeError:
        raise ServiceFault("invalid_backup_configuration", 400) from None


def trusted_backup_signers(settings: BackupSettings) -> tuple[TrustedBackupSigner, ...]:
    """Read bounded public keys from protected storage outside backup objects."""
    try:
        registry = decode_body(
            _read_file(Path(settings.trusted_signers_file), 65536, private=False, integrity=True)
        )
        if set(registry) != {"version", "signers"} or type(registry["version"]) is not int:
            raise ValueError
        entries = registry["signers"]
        if (
            registry["version"] != 1
            or not isinstance(entries, list)
            or not 1 <= len(entries) <= 100
        ):
            raise ValueError
        result: list[TrustedBackupSigner] = []
        seen: set[tuple[str, str, str]] = set()
        for entry in entries:
            if not isinstance(entry, dict) or set(entry) != {"keyId", "authorityRef", "publicKey"}:
                raise ValueError
            registration = _SignerRegistration.model_validate(entry)
            authority = registration.authorityRef
            public_key = base64.b64decode(registration.publicKey, validate=True)
            identity = (registration.keyId, authority.kind, authority.id)
            if identity in seen or len(public_key) != 32:
                raise ValueError
            seen.add(identity)
            result.append(TrustedBackupSigner(*identity, public_key))
        return tuple(result)
    except ValueError, TypeError, KeyError, ServiceFault:
        raise ServiceFault("invalid_backup_trust", 400) from None
