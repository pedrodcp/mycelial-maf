"""Classify the operator-only revocation relay without exporting source-local proof.

Independent custody remains outside backups. These exact source columns are
reviewed exclusions; neither enrollment nor a copied relay enables restored work.
The selected safe control DTOs remain identical to the frozen v33 projections.
"""

from mycelial.services.control_backup_v34 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v34 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v34 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v34 import TABLES as TABLES

REVOCATION_RECOVERY_ONLY_COLUMNS = {
    "recovery_revocation_enrollment": tuple(
        sorted(
            (
                "singleton",
                "profile_sha256",
                "authority_kind",
                "authority_id",
                "stream_id",
                "epoch",
                "service_id",
            )
        )
    ),
    "recovery_revocation_outbox": tuple(
        sorted(
            (
                "transaction_id",
                "target_sha256",
                "intent_receipt",
                "capsule",
                "terminal_receipt",
            )
        )
    ),
}
SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | REVOCATION_RECOVERY_ONLY_COLUMNS
