"""Extend the frozen v29 export catalogue with bounded event-source configuration.

The v29 profiles and migration remain immutable. Event schemas have their own
closed digest profile and their own first/original retention metadata; they are
not fabricated DefinitionRegistration values.
"""

from mycelial.services.control_backup_v29 import SOURCE_COLUMNS as SOURCE_COLUMNS_V29
from mycelial.services.control_backup_v29 import TABLES as TABLES_V29
from mycelial.services.control_backup_v29 import ControlTable

EVENT_SOURCE_RETENTION = ControlTable(
    "event_source_retention",
    "body_id,principal_id,source_id,type_name,type_version,sha256,collected_at,"
    "original_delete_by,effective_delete_by",
    "body_id",
)
TABLES = (*TABLES_V29, EVENT_SOURCE_RETENTION)
SOURCE_COLUMNS = SOURCE_COLUMNS_V29 | {
    EVENT_SOURCE_RETENTION.name: tuple(sorted(EVENT_SOURCE_RETENTION.columns)),
}
EVENT_BODY_COLUMNS = (
    "body_id",
    "principal_id",
    "source_id",
    "type_name",
    "type_version",
    "payload_schema",
    "sha256",
    "collected_at",
    "original_delete_by",
    "delete_by",
)
