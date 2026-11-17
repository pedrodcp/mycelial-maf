"""Classify local derived first plans without trusting archived capture receipts."""

from mycelial.services.control_backup_v41 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v41 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v41 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v41 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_derived_collection_outbox": tuple(
        sorted(
            (
                "content_id",
                "transaction_id",
                "request_binding_sha256",
                "collection_plan",
                "intent_receipt",
                "terminal_receipt",
            )
        )
    ),
}
