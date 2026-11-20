"""Exclude consent publication progress and local capture gaps from archived authority."""

from mycelial.services.control_backup_v59 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v59 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v59 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v59 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_consent_health": ("capture_gap", "latest_gap_xid", "singleton"),
    "recovery_consent_outbox": tuple(
        sorted(
            (
                "content_id",
                "before_revision",
                "after_revision",
                "transaction_id",
                "binding_sha256",
                "capsule",
                "profile_sha256",
                "intent_receipt",
                "terminal_receipt",
                "mutation_xid",
                "local_gap",
            )
        )
    ),
}
