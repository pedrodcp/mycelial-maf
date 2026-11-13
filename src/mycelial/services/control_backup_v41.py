"""Classify source-local claim relays without granting authority to restored receipts."""

from mycelial.services.control_backup_v40 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v40 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v40 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v40 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_allocation_claims": tuple(
        sorted(
            (
                "allocation_id",
                "goal_id",
                "transaction_id",
                "claim",
                "intent_receipt",
                "terminal_receipt",
            )
        )
    ),
}
