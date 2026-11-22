"""Classify local child-task relay state separately from the exported control records."""

from mycelial.services.control_backup_v77 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v77 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v77 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v77 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_child_changes": (
        "capsule",
        "change_id",
        "family",
        "intent_receipt",
        "mutation_xid",
        "ordinal",
        "profile_sha256",
        "subject",
        "terminal_receipt",
    ),
    "recovery_child_changes_enrollment": (
        "database_role",
        "profile_sha256",
        "singleton",
        "source_uid",
    ),
    "recovery_child_gaps": ("family", "first_change_id", "requester_id", "subject"),
}
