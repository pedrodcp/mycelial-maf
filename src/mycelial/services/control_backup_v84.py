"""Classify the local checkpoint limit relays separately from the exported control records."""

from mycelial.services.control_backup_v83 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v83 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v83 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v83 import TABLES as TABLES

# Schema 84 changes no exported column. The exported checkpoint and quarantine rows
# already hold both limits; these tables only describe their publication.
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_checkpoint_bound_gaps": ("checkpoint_id", "recorded_at"),
    "recovery_worker_checkpoint_quarantines": (
        "capsule",
        "capture_gap",
        "checkpoint_id",
        "intent_receipt",
        "terminal_receipt",
    ),
}
