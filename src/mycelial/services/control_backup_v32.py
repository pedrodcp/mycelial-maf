"""Classify safe network-copy and recipient identity metadata without body authority.

Publication provenance does not authorize a configuration backup. These fixed
metadata views preserve original clocks, identity pins and command fences only;
network capability bodies remain outside the exporter grant and stream.
"""

from mycelial.services.control_backup_v29 import ControlTable
from mycelial.services.control_backup_v30 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v30 import SOURCE_COLUMNS as SOURCE_COLUMNS_V30
from mycelial.services.control_backup_v30 import TABLES as TABLES_V30

NETWORK_RETENTION = ControlTable(
    "network_configuration_retention",
    "body_id,agent_id,name,version,sha256,source_owner_id,recipient_principal_id,"
    "publisher_principal_id,source_collected_at,source_original_delete_by,collected_at,original_delete_by,"
    "effective_delete_by",
    "body_id",
)
NETWORK_COMMANDS = ControlTable(
    "network_configuration_commands", "command_id,principal_id,request_sha256", "command_id"
)
RECIPIENTS = ControlTable(
    "configuration_recipients",
    "principal_id,network_id,issuer,subject,client_id,purpose,registered_at",
    "principal_id",
)
_NEW_TABLES = (NETWORK_RETENTION, NETWORK_COMMANDS, RECIPIENTS)
TABLES = (*TABLES_V30, *_NEW_TABLES)
SOURCE_COLUMNS = SOURCE_COLUMNS_V30 | {
    table.name: tuple(sorted(table.columns)) for table in _NEW_TABLES
}
