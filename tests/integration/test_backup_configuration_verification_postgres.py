"""Verify retained configuration against independently configured current bounds."""

from __future__ import annotations

import os
import platform
import time
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.operator import configure_retention
from mycelial.services.settings import ServiceFault
from tests.integration.test_backup_creation_postgres import creation_inputs, environment
from tests.integration.test_policy_postgres import policy

__all__ = ["creation_inputs", "environment"]
pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_BACKUP_CONFIGURATION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed configuration-aware encrypted backup qualification",
    ),
]


@pytest.mark.parametrize("policy_state", ["configured", "unconfigured", "unsynchronised"])
def test_configuration_backup_verification_obeys_current_operator_shortening(
    creation_inputs: dict[str, Any],
    policy_state: str,
) -> None:
    from mycelial.services.backup_creation import create_backup
    from mycelial.services.backup_crypto import verify_backup
    from mycelial.services.backup_rotation import rotate_backups
    from mycelial.services.backup_settings import BackupSettings
    from mycelial.services.control_exports import StreamingSnapshot

    e = creation_inputs["environment"]
    body = policy(e)
    body["name"] = "backup-current-bound-" + uuid4().hex
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    values = creation_inputs["settings"].model_dump()
    values.update(
        configuration_database=creation_inputs["exporter"].model_dump(),
        configuration_retention_seconds=e.settings.configuration_retention_seconds,
    )
    settings = BackupSettings.model_validate(values)
    try:
        with StreamingSnapshot(
            creation_inputs["exporter"],
            configuration_seconds=e.settings.configuration_retention_seconds,
            lock_file=creation_inputs["lock_file"],
        ) as snapshot:
            assert snapshot.configuration_bindings
            result = create_backup(
                snapshot,
                settings,
                age_binary=creation_inputs["age"],
                recipients=(creation_inputs["recipient"],),
                signing_key_file=creation_inputs["signing_key"],
                signing_key_id="creation-owner-2026",
            )
        identifier = UUID(result["backupId"])
        assert verify_backup(settings, identifier)["status"] == "authenticated"
        with e.operator.begin() as connection:
            configure_retention(
                connection, e.settings.model_copy(update={"configuration_retention_seconds": 1})
            )
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="backup_expired"):
            verify_backup(settings, identifier)
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
        with pytest.raises(ServiceFault, match="backup_expired"):
            verify_backup(settings, identifier)
        if policy_state == "unconfigured":
            with e.operator.begin() as connection:
                configure_retention(
                    connection,
                    e.settings.model_copy(update={"configuration_retention_seconds": None}),
                )
            # A missing active policy closes use, but cannot postpone an already known floor.
            with pytest.raises(ServiceFault) as unavailable:
                verify_backup(settings, identifier)
            assert unavailable.value.code in {"backup_expired", "backup_configuration_unavailable"}
        elif policy_state == "unsynchronised":
            settings = settings.model_copy(update={"configuration_retention_seconds": 1})
            # A stricter local profile closes use until sync, without erasing the past floor.
            with pytest.raises(ServiceFault, match="^configuration_policy_sync_required$"):
                verify_backup(settings, identifier)
        with e.operator.connect() as connection:
            clocks = connection.execute(
                text(
                    "SELECT body_id,collected_at,original_delete_by,effective_delete_by "
                    "FROM control.configuration_retention ORDER BY body_id"
                )
            ).all()
        rotated = rotate_backups(settings)
        assert rotated["removedBackups"] == 1
        assert not any(creation_inputs["directory"].glob(str(identifier) + ".*"))
        with e.operator.connect() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT body_id,collected_at,original_delete_by,effective_delete_by "
                        "FROM control.configuration_retention ORDER BY body_id"
                    )
                ).all()
                == clocks
            )
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
