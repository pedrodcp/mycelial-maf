"""Exclude first-bound proposals and local publication progress from archived authority."""

from mycelial.services.control_backup_v63 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v63 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v63 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v63 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_retention_enrollment": tuple(
        sorted(
            (
                "record_kind",
                "profile_sha256",
                "trust_sha256",
                "producer_service_id",
                "producer_key_id",
                "capture_gap",
            )
        )
    ),
    "recovery_retention_records": tuple(
        sorted(
            (
                "record_kind",
                "record_id",
                "record_key_sha256",
                "profile_sha256",
                "bound_plan",
                "intent_receipt",
                "admission_xid",
                "completion",
                "completion_xid",
                "terminal_receipt",
            )
        )
    ),
}
