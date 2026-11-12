"""Check protected operator configuration independently of archive contents."""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pytest

from mycelial.services.backup_settings import load_backup_settings
from mycelial.services.settings import ServiceFault


@pytest.mark.parametrize("archive_credential", [None, "assertionKeyFile", "proofKeyFile", "caFile"])
def test_network_backup_profile_uses_independent_configuration_credentials(
    tmp_path: Path, archive_credential: str | None
) -> None:
    """A network operator selects a separate profile outside the shared archive pool."""
    directory = tmp_path / "backups"
    directory.mkdir(mode=0o700)
    profile = tmp_path / "network-backup.json"
    network, principal = str(uuid4()), str(uuid4())
    profile.write_text(
        json.dumps(
            {
                "version": 1,
                "networkId": network,
                "principalId": principal,
                "issuer": "https://identity.example.test/",
                "clientId": "separate-network-backup",
                "tokenEndpoint": "https://identity.example.test/token",
                "assertionKeyFile": str(tmp_path / "backup-assertion.jwk"),
                "proofKeyFile": str(tmp_path / "backup-proof.jwk"),
            }
        )
    )
    profile.chmod(0o600)
    config = tmp_path / "backup.toml"
    config.write_text(
        "\n".join(
            [
                "version = 1",
                f"directory = {json.dumps(str(directory))}",
                'authority_kind = "network"',
                f"authority_id = {json.dumps(network)}",
                f"trusted_signers_file = {json.dumps(str(tmp_path / 'trusted-signers.json'))}",
                f"network_backup_profile = {json.dumps(str(profile))}",
                "configuration_retention_seconds = 600",
                "[configuration_database]",
                'host = "database.example.test"',
                "port = 5432",
                'name = "network_control"',
                'role = "network_backup_exporter"',
                f"password_file = {json.dumps(str(tmp_path / 'exporter.password'))}",
                f"ca_file = {json.dumps(str(tmp_path / 'database-ca.pem'))}",
            ]
        )
        + "\n"
    )
    config.chmod(0o600)
    if archive_credential is not None:
        content = json.loads(profile.read_text())
        credential = directory / "archive-controlled-credential"
        credential.write_text("synthetic archive-controlled credential")
        credential.chmod(0o600)
        content[archive_credential] = str(credential)
        profile.write_text(json.dumps(content))
        with pytest.raises(ServiceFault, match="^invalid_backup_configuration$"):
            load_backup_settings(config)
        return
    loaded = load_backup_settings(config)
    assert loaded.model_dump()["network_backup_profile"] == str(profile)
    assert loaded.authority_id == network
    assert loaded.configuration_database is not None
    assert loaded.configuration_database.role == "network_backup_exporter"
