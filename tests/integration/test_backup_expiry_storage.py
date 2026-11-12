"""Enforce signed backup deletion deadlines at the native operator SDK seam."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from tests.integration.test_backup_crypto_cli import signed_backup

__all__ = ["signed_backup"]
pytestmark = pytest.mark.skipif(
    os.environ.get("MYCELIAL_BACKUP_INTEGRATION") != "1",
    reason="requires an explicitly provisioned maintained age binary",
)


def test_operator_removes_authenticated_absolute_expiry_without_storage_pressure(
    signed_backup: dict[str, Any],
) -> None:
    """A signed deletion deadline applies even when the host pool has ample capacity."""
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.backup_rotation import rotate_backups
    from mycelial.services.backup_settings import load_backup_settings
    from mycelial.services.settings import ServiceFault

    directory: Path = signed_backup["directory"]
    live_id = signed_backup["backup_id"]
    cipher = (directory / f"{live_id}.age").read_bytes()
    now = datetime.now(UTC).replace(microsecond=0)

    def expired_copy(signer: Ed25519PrivateKey) -> str:
        backup_id = str(uuid4())
        envelope = json.loads(json.dumps(signed_backup["envelope"]))
        envelope["manifest"].update(
            backupId=backup_id,
            createdAt=(now - timedelta(hours=2)).isoformat().replace("+00:00", "Z"),
            deleteBy=(now - timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
        )
        canonical = rfc8785.dumps(envelope)
        for suffix, content in (
            ("age", cipher),
            ("manifest.json", canonical),
            ("sig", signer.sign(b"mycelial-control-backup-v1\x00" + canonical)),
        ):
            path = directory / f"{backup_id}.{suffix}"
            path.write_bytes(content)
            path.chmod(0o600)
        return backup_id

    expired_id = expired_copy(signed_backup["signer"])
    untrusted_id = expired_copy(Ed25519PrivateKey.generate())
    opaque = directory / "opaque-unverified-object"
    opaque.write_bytes(b"opaque data must remain untouched")
    settings = load_backup_settings(signed_backup["config"])
    with pytest.raises(ServiceFault, match="^backup_expired$"):
        verify_backup(settings, UUID(expired_id))
    result = rotate_backups(settings)
    assert result["removedBackups"] == 1
    assert not any(directory.glob(expired_id + ".*"))
    assert verify_backup(settings, UUID(live_id))["status"] == "authenticated"
    assert len(list(directory.glob(untrusted_id + ".*"))) == 3
    assert opaque.read_bytes() == b"opaque data must remain untouched"
