"""Authenticate encrypted control backups without decrypting retained content."""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import rfc8785
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from mycelial.services.backup_settings import (
    BackupSettings,
    trusted_backup_signers,
    validate_backup_settings,
)
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

SIGNATURE_DOMAIN = b"mycelial-control-backup-v1\x00"
MAX_CIPHERTEXT_BYTES = 20 * 1024 * 1024 * 1024


def _open_object(directory: int, name: str, limit: int) -> int:
    descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    info = os.fstat(descriptor)
    if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= limit:
        os.close(descriptor)
        raise ServiceFault("unsafe_backup_object", 400)
    return descriptor


def _read_object(directory: int, name: str, limit: int) -> bytes:
    with os.fdopen(_open_object(directory, name, limit), "rb") as stream:
        value = stream.read(limit + 1)
    if len(value) > limit:
        raise ServiceFault("unsafe_backup_object", 400)
    return value


def verify_backup(
    settings: BackupSettings,
    backup_id: UUID,
    *,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> dict[str, Any]:
    """Verify detached owner authority, immutable expiry and streamed ciphertext digest.

    Authentication does not establish decryptability, restore safety or a recovery objective.
    The archive supplies no trusted key and this operation never accesses plaintext.
    """
    directory = -1
    try:
        validate_backup_settings(settings)
        directory = os.open(settings.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(directory)
        if info.st_uid not in {0, os.getuid()} or stat.S_IMODE(info.st_mode) & 0o022:
            raise ServiceFault("unsafe_backup_directory", 400)
        raw = _read_object(directory, f"{backup_id}.manifest.json", 1048576)
        envelope = decode_body(raw)
        if set(envelope) != {"manifest", "configurationBindings"} or rfc8785.dumps(envelope) != raw:
            raise ServiceFault("invalid_backup_manifest", 400)
        manifest = envelope["manifest"]
        if not isinstance(manifest, dict):
            raise ServiceFault("invalid_backup_manifest", 400)
        validate_record("BackupControlManifest", manifest)
        if manifest["backupId"] != str(backup_id) or manifest["authorityRef"] != {
            "kind": settings.authority_kind,
            "id": settings.authority_id,
        }:
            raise ServiceFault("backup_authority_mismatch", 403)
        signer = next(
            (
                key
                for key in trusted_backup_signers(settings)
                if key.key_id == manifest["signingKeyId"]
                and key.authority_kind == settings.authority_kind
                and key.authority_id == settings.authority_id
            ),
            None,
        )
        if signer is None:
            raise ServiceFault("untrusted_backup_signer", 403)
        signature = _read_object(directory, f"{backup_id}.sig", 64)
        if len(signature) != 64:
            raise ServiceFault("invalid_backup_signature", 403)
        Ed25519PublicKey.from_public_bytes(signer.public_key).verify(
            signature, SIGNATURE_DOMAIN + raw
        )
        created = datetime.fromisoformat(manifest["createdAt"])
        expires = datetime.fromisoformat(manifest["deleteBy"])
        now = clock()
        if created > now or expires <= created or expires > created + timedelta(days=7):
            raise ServiceFault("invalid_backup_lifetime", 400)
        if expires <= now:
            raise ServiceFault("backup_expired", 410)
        bindings = envelope["configurationBindings"]
        if not isinstance(bindings, list) or bindings:
            raise ServiceFault("unsupported_backup_bindings", 400)
        digest = hashlib.sha256()
        size = 0
        with os.fdopen(
            _open_object(directory, f"{backup_id}.age", MAX_CIPHERTEXT_BYTES), "rb"
        ) as stream:
            header = stream.read(22)
            if header != b"age-encryption.org/v1\n":
                raise ServiceFault("invalid_backup_ciphertext", 400)
            digest.update(header)
            size += len(header)
            while chunk := stream.read(1048576):
                size += len(chunk)
                if size > MAX_CIPHERTEXT_BYTES:
                    raise ServiceFault("unsafe_backup_object", 400)
                digest.update(chunk)
        if digest.hexdigest() != manifest["ciphertextSha256"]:
            raise ServiceFault("backup_ciphertext_mismatch", 403)
        # Hashing a bounded but large archive must not extend its signed lifetime.
        if expires <= clock():
            raise ServiceFault("backup_expired", 410)
        return {
            "backupId": str(backup_id),
            "status": "authenticated",
            "deleteBy": manifest["deleteBy"],
        }
    except InvalidSignature:
        raise ServiceFault("invalid_backup_signature", 403) from None
    except OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("invalid_backup_object", 400) from None
    finally:
        if directory >= 0:
            os.close(directory)
