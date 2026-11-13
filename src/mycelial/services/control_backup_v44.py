"""Classify first provider observations as source-local recovery-only exclusions."""

from mycelial.services.control_backup_v43 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v43 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v43 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v43 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_allocation_observations": tuple(
        sorted(
            (
                "allocation_id",
                "goal_id",
                "transaction_id",
                "observation",
                "intent_receipt",
                "terminal_receipt",
            )
        )
    )
}
