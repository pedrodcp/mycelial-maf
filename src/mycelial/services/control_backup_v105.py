"""Add the held identities of a restored agent; every earlier family keeps its columns."""

from mycelial.services.control_backup_v29 import ControlTable
from mycelial.services.control_backup_v104 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v104 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v104 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v104 import TABLES as PREVIOUS_TABLES

# A second restore must refuse the same identities, so an archive has to carry them.
HOLDS = ControlTable("restored_holds", "kind,identity_sha256", "kind,identity_sha256")
TABLES = (*PREVIOUS_TABLES, HOLDS)
# The gate itself is not archived: another restore always starts with each class closed.
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    HOLDS.name: tuple(sorted(HOLDS.columns)),
    "restore_state": tuple(
        sorted(
            (
                "singleton",
                "restore_id",
                "backup_id",
                "closed_epoch",
                "head_sequence",
                "head_sha256",
                "projection_sha256",
                "restored_at",
            )
        )
    ),
    "restore_enablements": tuple(
        sorted(
            (
                "class",
                "revision",
                "enabled",
                "epoch",
                "head_sequence",
                "head_sha256",
                "policy_activation_id",
                "evidence_sha256",
                "starts_at",
                "ends_at",
                "changed_at",
            )
        )
    ),
}
