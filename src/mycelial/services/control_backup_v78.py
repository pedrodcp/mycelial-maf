"""Classify action relay storage while retaining the existing safe archive DTO."""

from mycelial.services.control_backup_v77 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v77 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v77 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v77 import TABLES as TABLES

_MARKERS = {
    "action_reconciliations": ("recovery_change_id",),
    "approvals": ("recovery_change_id",),
    "broker_actions": ("recovery_proposal_id", "recovery_receipt_id"),
    "configuration_claims": ("recovery_action_change_id",),
    "disclosure_decisions": ("recovery_action_change_id",),
    "disclosure_sends": ("recovery_action_change_id",),
    "work_attempts": ("recovery_action_change_id",),
}

SOURCE_COLUMNS = (
    PREVIOUS_SOURCE_COLUMNS
    | {
        table: tuple(sorted((*PREVIOUS_SOURCE_COLUMNS[table], *markers)))
        for table, markers in _MARKERS.items()
    }
    | {
        "recovery_action_change_enrollment": (
            "database_role",
            "profile_sha256",
            "singleton",
            "source_uid",
        ),
        "recovery_action_change_gaps": ("change_id", "family", "mutation_xid", "subject"),
        "recovery_action_change_health": ("gap_overflow", "singleton"),
        "recovery_action_changes": (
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
    }
)
