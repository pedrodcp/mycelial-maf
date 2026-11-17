"""Exclude source-local action enrollment and publication progress from control archives."""

from mycelial.services.control_backup_v44 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v44 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v44 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v44 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_action_enrollment": ("profile_sha256", "singleton"),
    "recovery_action_claims": ("action_id", "capsule", "intent_receipt", "terminal_receipt"),
}
