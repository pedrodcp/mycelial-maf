"""Classify local file plans/completion as reviewed recovery-only exclusions."""

from mycelial.services.control_backup_v42 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v42 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v42 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v42 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_file_collection_enrollment": tuple(
        sorted(
            (
                "singleton",
                "profile_sha256",
                "authority_id",
                "owner_id",
                "stream_id",
                "epoch",
                "service_id",
            )
        )
    ),
    "recovery_file_collection_outbox": tuple(
        sorted(
            (
                "content_id",
                "transaction_id",
                "inputs",
                "collection_plan",
                "intent_receipt",
                "completion",
                "terminal_receipt",
            )
        )
    ),
}
