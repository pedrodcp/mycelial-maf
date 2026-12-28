"""Classify local relay reclaim state separately from the exported control records."""

from mycelial.services.control_backup_v81 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v81 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v81 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v81 import TABLES as TABLES

# Schema 82 changes no exported column. The reclaim tables describe local relay
# rows only; custody holds every reclaimed change, so they are never exported.
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_relay_charges": ("control_bytes", "publisher_id", "relay_key", "relay_kind"),
    "recovery_relay_reclaim_batch": (
        "operation",
        "relay_keys",
        "relay_kind",
        "singleton",
        "terminal_hashes",
    ),
    "recovery_relay_reclaim_role": ("database_role", "singleton"),
    "recovery_relay_tombstones": (
        "facts",
        "head_change_key",
        "head_ordinal",
        "relay_kind",
        "row_key",
        "sealed_xid",
        "subject",
        "terminal_receipt",
    ),
}
