"""Retain the frozen first-bound catalogue without exporting local capture progress."""

from mycelial.services.control_backup_v71 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v71 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v71 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v71 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_retention_records": tuple(
        sorted(
            (
                *PREVIOUS_SOURCE_COLUMNS["recovery_retention_records"],
                "removal_intent_receipt",
                "removal_admission_xid",
                "removal_progress",
                "removal_completion_xid",
                "removal_terminal_receipt",
                "removal_gap",
            )
        )
    ),
}
