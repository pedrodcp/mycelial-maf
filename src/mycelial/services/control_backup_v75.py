"""Classify the source-local replay quota measurement without exporting it."""

from mycelial.services.control_backup_v74 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v74 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v74 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v74 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "storage_usage": ("control_bytes", "payload_bytes", "proof_replay_bytes", "singleton"),
}
