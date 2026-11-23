"""Classify local delivery relay state separately from the exported control records."""

from mycelial.services.control_backup_v80 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v80 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v80 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v80 import TABLES as TABLES

# Schema 81 changes no exported column (decision 3). Only the three new local
# relay tables are classified here; they are never exported.
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_delivery_changes": (
        "capsule",
        "change_id",
        "family",
        "intent_receipt",
        "mutation_xid",
        "ordinal",
        "profile_sha256",
        "row_id",
        "subject",
        "terminal_receipt",
    ),
    "recovery_delivery_enrollment": (
        "database_role",
        "profile_sha256",
        "singleton",
        "source_uid",
    ),
    "recovery_delivery_gaps": ("family", "first_change_id", "principal_id", "row_id", "subject"),
}
