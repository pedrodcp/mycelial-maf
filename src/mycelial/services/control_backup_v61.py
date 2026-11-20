"""Exclude local staging proposals, partial outcomes, and publication progress from archives."""

from mycelial.services.control_backup_v60 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v60 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v60 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v60 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_file_staging_health": ("capture_gap", "latest_gap_xid", "singleton"),
    "recovery_file_staging": tuple(
        sorted(
            (
                "staging_id",
                "content_id",
                "previous_token",
                "profile_sha256",
                "staging_plan",
                "due_at",
                "intent_receipt",
                "admission_xid",
                "end_outcome",
                "ended_at",
                "end_xid",
                "completion",
                "completion_xid",
                "terminal_receipt",
            )
        )
    ),
}
