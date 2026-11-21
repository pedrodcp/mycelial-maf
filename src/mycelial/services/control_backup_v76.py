"""Classify source-local confirmed quota holds without exporting release authority."""

from mycelial.services.control_backup_v75 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v75 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v75 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v75 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "retention_removals": tuple(
        sorted(
            (
                *PREVIOUS_SOURCE_COLUMNS["retention_removals"],
                "quota_applied_at",
                "quota_publisher_bytes",
                "quota_publisher_change_id",
                "quota_publisher_id",
                "quota_refund_id",
                "quota_storage_bytes",
            )
        )
    ),
}
