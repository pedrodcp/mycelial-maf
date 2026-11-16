"""Classify receipt-observation progress without exporting source-local recovery state."""

from mycelial.services.control_backup_v46 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v46 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v46 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v46 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_action_observations": (
        "action_id",
        "capsule",
        "intent_receipt",
        "terminal_receipt",
    ),
}
