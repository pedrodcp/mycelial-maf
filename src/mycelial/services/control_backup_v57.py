"""Exclude checkpoint publication relays while retaining safe control metadata."""

from mycelial.services.control_backup_v56 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v56 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v56 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v56 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_worker_checkpoints": (
        "capsule",
        "checkpoint_id",
        "intent_receipt",
        "job_id",
        "task_id",
        "terminal_receipt",
        "transaction_id",
    ),
}
