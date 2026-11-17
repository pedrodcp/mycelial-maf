"""Classify task-accounting relays without treating source progress as archive authority."""

from mycelial.services.control_backup_v48 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v48 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v48 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v48 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_allocation_tasks": (
        "allocation_id",
        "before_revision",
        "capsule",
        "goal_id",
        "intent_receipt",
        "terminal_receipt",
        "transaction_id",
    ),
}
