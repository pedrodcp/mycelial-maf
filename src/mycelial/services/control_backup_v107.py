"""Add the administrator history; every earlier family keeps its columns."""

from mycelial.services.control_backup_v29 import ControlTable
from mycelial.services.control_backup_v105 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v105 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v105 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v105 import TABLES as PREVIOUS_TABLES

CHANGES = ControlTable(
    "administrator_changes",
    "revision,recovery_id,action,administrator_id,reason_code,operator_role,"
    "authenticated_at,recorded_at",
    "revision",
)
TABLES = (*PREVIOUS_TABLES, CHANGES)
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {CHANGES.name: tuple(sorted(CHANGES.columns))}
