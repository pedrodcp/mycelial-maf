"""Classify local operator floor plans and gaps as reviewed archive exclusions.

Frozen safe DTO projections remain unchanged. Restored copies of local profile
pins, operation proposals and custody receipts never authenticate current policy
or complete capture coverage; recovery needs independent current evidence.
"""

from mycelial.services.control_backup_v38 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v38 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v38 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v38 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "recovery_retention_floor_enrollment": tuple(
        sorted(
            (
                "singleton",
                "profile_sha256",
                "authority_id",
                "owner_id",
                "stream_id",
                "epoch",
                "service_id",
                "database_role",
                "source_uid",
            )
        )
    ),
    "recovery_retention_floor_operations": tuple(
        sorted(
            (
                "operation_id",
                "transaction_id",
                "request_binding_sha256",
                "before_revision",
                "after_revision",
                "desired_periods",
                "capsule",
                "intent_receipt",
                "terminal_receipt",
                "applied_periods",
                "applied_revision",
                "mutation_xid",
                "local_gap",
            )
        )
    ),
}
