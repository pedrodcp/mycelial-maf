"""Classify provider capture relays as excluded progress, never restore authority."""

from mycelial.services.control_backup_v49 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v49 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v49 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v49 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_work_enrollment": ("profile_sha256", "singleton"),
    "recovery_work_acceptances": (
        "capsule",
        "intent_receipt",
        "request_id",
        "requester_id",
        "task_id",
        "terminal_receipt",
        "transaction_id",
    ),
}
