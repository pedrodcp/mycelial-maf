"""Exclude approval/task capture progress from restored execution authority."""

from mycelial.services.control_backup_v50 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v50 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v50 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v50 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_work_acceptances": (
        "approval_id",
        *PREVIOUS_SOURCE_COLUMNS["recovery_work_acceptances"],
    ),
}
