"""Classify local allocation-closure relays without trusting archived publication flags."""

from mycelial.services.control_backup_v39 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v39 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v39 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v39 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_allocation_closures": tuple(
        sorted(
            (
                "allocation_id",
                "goal_id",
                "transaction_id",
                "capsule",
                "intent_receipt",
                "terminal_receipt",
            )
        )
    ),
}
