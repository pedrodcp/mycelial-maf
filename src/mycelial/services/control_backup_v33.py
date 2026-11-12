"""Add the fixed network body-view shape without broadening control-source columns."""

from dataclasses import replace

from mycelial.services.control_backup_v29 import APPROVAL, APPROVAL_BINDING, CLAIM, CONTEXT
from mycelial.services.control_backup_v32 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v32 import SOURCE_COLUMNS as SOURCE_COLUMNS
from mycelial.services.control_backup_v32 import TABLES as PREVIOUS_TABLES

CLAIM_WITH_ARCHIVE = {**CLAIM, "backupId": "uuid"}
APPROVAL_WITH_ARCHIVE = {
    **APPROVAL,
    "binding": {**APPROVAL_BINDING, "context": {**CONTEXT, "backupId": "uuid"}},
}
TABLES = tuple(
    replace(
        table,
        json_fields=tuple(
            (
                name,
                CLAIM_WITH_ARCHIVE
                if table.name == "configuration_claims" and name == "record"
                else APPROVAL_WITH_ARCHIVE
                if table.name == "approvals" and name == "record"
                else profile,
            )
            for name, profile in table.json_fields
        ),
    )
    if table.name in {"configuration_claims", "approvals"}
    else table
    for table in PREVIOUS_TABLES
)

NETWORK_BODY_COLUMNS = (
    "body_id",
    "agent_id",
    "name",
    "version",
    "sha256",
    "body",
    "source_owner_id",
    "recipient_principal_id",
    "publisher_principal_id",
    "source_collected_at",
    "source_original_delete_by",
    "collected_at",
    "original_delete_by",
    "effective_delete_by",
    "delete_by",
)
