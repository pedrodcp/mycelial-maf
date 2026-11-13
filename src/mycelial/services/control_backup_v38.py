"""Classify source issuance relays without trusting their archived publication flags."""

from mycelial.services.control_backup_v37 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v37 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v37 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v37 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_accounting_enrollment": tuple(
        sorted(
            (
                "singleton",
                "profile_sha256",
                "authority_kind",
                "authority_id",
                "owner_id",
                "stream_id",
                "epoch",
                "service_id",
            )
        )
    ),
    "recovery_accounting_outbox": tuple(
        sorted(
            (
                "allocation_id",
                "transaction_id",
                "inputs",
                "issuance_plan",
                "intent_receipt",
                "terminal_receipt",
            )
        )
    ),
}
