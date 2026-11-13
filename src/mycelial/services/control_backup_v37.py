"""Classify first-collection relays and policy revision without trusting their copies.

The selected safe DTOs remain frozen v33 projections. Source-local enrollment,
collection plans/receipts and the policy counter are reviewed exclusions; current
independent custody must supply their authority during recovery.
"""

from mycelial.services.control_backup_v36 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v36 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v36 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v36 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "retention_policy": tuple(sorted((*PREVIOUS_SOURCE_COLUMNS["retention_policy"], "revision"))),
    "recovery_collection_enrollment": tuple(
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
    "recovery_collection_outbox": tuple(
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
