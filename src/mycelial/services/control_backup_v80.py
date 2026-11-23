"""Classify local session relay state separately from the exported control records."""

from mycelial.services.control_backup_v79 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v79 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v79 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v79 import TABLES as TABLES

# Schema 80 drops four foreign keys (the three ``worker_jobs`` references of
# decision 4 and the checkpoint-removal creation reference of decision 40) and
# adds guard triggers (including the append-only ``worker_history`` guard); it
# changes no exported columns. The removal marker stays
# local relay state classified by schema 58. Only the two new local relay tables
# are classified here.
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_session_changes": (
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
    "recovery_session_gaps": ("family", "first_change_id", "subject"),
}
