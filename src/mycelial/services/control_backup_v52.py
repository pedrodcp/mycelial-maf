"""Exclude first launch custody progress from restored execution authority."""

from mycelial.services.control_backup_v51 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v51 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v51 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v51 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_worker_launches": (
        "capsule",
        "intent_receipt",
        "job_id",
        "task_id",
        "terminal_receipt",
        "transaction_id",
    ),
}
