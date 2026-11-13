"""Classify source-capture bookkeeping without archiving independent recovery evidence.

Enrollment and the SQL relay are source-local recovery mechanisms. Copying them
would not establish independent custody, completeness or permission to execute.
Their exact columns are accounted for but intentionally have no archive view.
"""

from mycelial.services.control_backup_v33 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v33 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v33 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v33 import TABLES as TABLES

RECOVERY_ONLY_COLUMNS = {
    "recovery_capture_enrollment": tuple(
        sorted(
            (
                "singleton",
                "profile_sha256",
                "authority_id",
                "stream_id",
                "epoch",
                "service_id",
            )
        )
    ),
    "recovery_journal_outbox": tuple(
        sorted(
            (
                "transaction_id",
                "after_generation",
                "intent_receipt",
                "capsule",
                "terminal_receipt",
            )
        )
    ),
}
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | RECOVERY_ONLY_COLUMNS
