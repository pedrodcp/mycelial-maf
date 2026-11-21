"""Classify authority relays and local guards as source-only capture state."""

from mycelial.services.control_backup_v72 import EVENT_BODY_COLUMNS as EVENT_BODY_COLUMNS
from mycelial.services.control_backup_v72 import NETWORK_BODY_COLUMNS as NETWORK_BODY_COLUMNS
from mycelial.services.control_backup_v72 import SOURCE_COLUMNS as PREVIOUS_SOURCE_COLUMNS
from mycelial.services.control_backup_v72 import TABLES as TABLES

SOURCE_COLUMNS = PREVIOUS_SOURCE_COLUMNS | {
    "activation_slots": (
        "activation_id",
        "recovery_gap",
        "recovery_gap_body_sha256",
        "recovery_gap_change_id",
        "recovery_sequence",
        "revision",
        "slot",
    ),
    "membership_observations": tuple(
        sorted(
            (
                *PREVIOUS_SOURCE_COLUMNS["membership_observations"],
                "recovery_gap",
                "recovery_hold",
                "recovery_hold_conflict",
                "recovery_hold_expires_at",
                "recovery_hold_revision",
                "recovery_hold_state",
                "recovery_sequence",
            )
        )
    ),
    "recovery_authority_enrollment": ("database_role", "profile_sha256", "singleton", "source_uid"),
    "recovery_authority_outbox": (
        "capsule",
        "change_id",
        "intent_receipt",
        "mutation_xid",
        "profile_sha256",
        "sequence",
        "subject",
        "terminal_receipt",
        "topic",
    ),
}
