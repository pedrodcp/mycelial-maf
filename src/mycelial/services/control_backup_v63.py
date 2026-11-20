"""Exclude received proposal and publication progress from archived authority."""

from mycelial.services.control_backup_v62 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v62 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v62 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v62 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_received_collections": tuple(
        sorted(
            (
                "content_id",
                "profile_sha256",
                "collection_plan",
                "intent_receipt",
                "admission_xid",
                "completion",
                "completion_xid",
                "terminal_receipt",
            )
        )
    ),
}
