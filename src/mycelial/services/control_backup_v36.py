"""Exclude source-local deletion publication progress from independently trusted recovery."""

from mycelial.services.control_backup_v35 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v35 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v35 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v35 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_deletion_enrollment": ("profile_sha256", "singleton"),
    "recovery_deletion_publications": ("content_id", "terminal_receipt"),
}
