"""Classify source-local maintenance evidence outside the archive views."""

from mycelial.services.control_backup_v76 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v76 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v76 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v76 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "goal_evaluations": tuple(
        sorted(
            (
                *PREVIOUS_SOURCE_COLUMNS["goal_evaluations"],
                "quota_event_operation_id",
                "quota_operation_id",
            )
        )
    ),
    "storage_usage": tuple(
        sorted((*PREVIOUS_SOURCE_COLUMNS["storage_usage"], "retention_metadata_bytes"))
    ),
    "retention_removals": tuple(
        sorted((*PREVIOUS_SOURCE_COLUMNS["retention_removals"], "quota_can_fuse_metadata"))
    ),
    "retention_health": tuple(
        sorted(
            (
                *PREVIOUS_SOURCE_COLUMNS["retention_health"],
                "quota_frozen_applied",
                "quota_frozen_bytes",
                "quota_frozen_id",
                "quota_frozen_sha256",
                "quota_metadata_gap",
                "quota_open_bytes",
                "quota_open_sha256",
            )
        )
    ),
}
