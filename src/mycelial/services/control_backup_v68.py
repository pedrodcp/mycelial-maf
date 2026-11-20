"""Retain the frozen first-bound catalogue without exporting local capture progress."""

from mycelial.services.control_backup_v67 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v67 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v67 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v67 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "retention_health": tuple(
        sorted((*PREVIOUS_SOURCE_COLUMNS["retention_health"], "capture_gap"))
    ),
}
