"""Classify membership progress while excluding it from archived control records."""

from mycelial.services.control_backup_v47 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v47 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v47 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v47 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_membership_enrollment": (
        "database_role",
        "profile_sha256",
        "singleton",
        "source_uid",
    ),
    "recovery_membership_changes": (
        "actor_id",
        "after_revision",
        "agent_id",
        "capsule",
        "command_id",
        "event_id",
        "intent_receipt",
        "terminal_receipt",
    ),
}
