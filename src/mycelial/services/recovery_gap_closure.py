"""Close capture gaps that a fenced baseline replaces during a planned stop.

A gap says that the source changed and that custody has no proof. The baseline
holds the actual state of each source row, so it replaces the missing proof for
later changes. It does not prove when or why the row changed. The custodian signs
the exact set before the source removes it.

A closed gap releases no capacity, confirms no stop or effect and refunds no usage.
A gap stays open when no source row explains it, or while it is the only mark that a row still
holds a queue place (an expired event without the signed record of its expiry).
A closed gap also permits nothing: a blocked member and a revoked policy stay as they are.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.recovery_journal import MAX_CLOSED_GAPS, ClosedGaps
from mycelial.services.settings import ServiceFault

GAP_DOMAIN = b"mycelial-recovery-closed-gaps-v1\x00"


@dataclass(frozen=True)
class _GapRule:
    """Name one fixed gap store, its identity columns and the rows that may close."""

    table: str
    identity: str
    closable: str
    # A flag is cleared in place. A row of a gap table is removed.
    flag: str | None = None
    # Other columns of a flag that a table constraint ties to it.
    tied: tuple[str, ...] = ()


def _owned(families: dict[str, tuple[str, str]]) -> str:
    """Require the owning source row of each family; an unknown family never closes."""
    return " OR ".join(
        f"(g.family='{family}' AND EXISTS(SELECT FROM control.{table} o "  # noqa: S608
        f"WHERE o.{key}=g.subject))"
        for family, (table, key) in families.items()
    )


_INSTANCE = "EXISTS(SELECT FROM control.instance i WHERE i.instance_id=g.subject)"

_RULES = (
    _GapRule(
        "recovery_accounting_gaps",
        "g.family,g.subject::text,g.first_change_id::text",
        f"(g.family IN ('work_capacity','storage_usage') AND {_INSTANCE}) OR "
        + _owned(
            {
                "goals": ("goals", "goal_id"),
                "publication_usage": ("publication_usage", "principal_id"),
                "request_allocations": ("request_allocations", "allocation_id"),
            }
        ),
    ),
    # The owning row names the change that it needs. Without that signed change it
    # stays denied, so this only stops the gap from blocking other work.
    _GapRule(
        "recovery_action_change_gaps",
        "g.family,g.subject::text,g.change_id::text",
        _owned(
            {
                "approvals": ("approvals", "approval_id"),
                "broker_actions": ("broker_actions", "action_id"),
                "configuration_claims": ("configuration_claims", "claim_id"),
                "disclosure_decisions": ("disclosure_decisions", "disclosure_id"),
                "disclosure_sends": ("disclosure_sends", "action_id"),
                "work_attempts": ("work_attempts", "action_id"),
            }
        ),
    ),
    _GapRule("recovery_action_change_health", "'gap_overflow'", "true", "gap_overflow"),
    # A child change names its earlier state from the live row, not from an old record.
    # A stop of a child still needs a signed record that agrees with the live row.
    _GapRule(
        "recovery_child_gaps",
        "g.family,g.subject::text,g.first_change_id::text",
        _owned(
            {
                "goal_work": ("goal_work", "action_id"),
                "work_attempts": ("work_attempts", "action_id"),
                "work_tasks": ("work_tasks", "task_id"),
            }
        ),
    ),
    # A lost job keeps its hold on its own row, and only a signed stop with evidence of the
    # supervisor releases it. That stop names the signed launch or start of the job, not the
    # missed revocation. For a continued job it also proves that nothing else changed.
    _GapRule(
        "recovery_session_gaps",
        "g.family,g.subject::text,g.first_change_id::text",
        "(g.family='worker_jobs' AND EXISTS(SELECT FROM control.worker_jobs o "
        "WHERE o.job_id=g.subject AND (EXISTS(SELECT FROM control.recovery_worker_launches l "
        "WHERE l.job_id=o.job_id) OR EXISTS(SELECT FROM control.recovery_session_changes c "
        "WHERE c.family='worker_jobs' AND c.subject=o.job_id AND c.terminal_receipt IS NOT NULL "
        "AND c.capsule#>>'{plan,operation}'='job_continued')) "
        "AND NOT o.session_active AND o.job->>'state'='lost' "
        "AND o.session->>'state'='revoked')) OR "
        "(g.family='decision_jobs' AND EXISTS(SELECT FROM control.decision_jobs o "
        "WHERE o.job_id=g.subject AND o.occupied AND o.job->>'state'='lost' "
        "AND o.session->>'state'='revoked'))",
    ),
    # The adoption sweep records a stop receipt without a relay. The gap of an expired event
    # is the only mark of its held queue place, so the agent first signs the missed expiry
    # and releases the place. Cleanup leaves the same row state, but it releases the place.
    _GapRule(
        "recovery_delivery_gaps",
        "g.family,g.subject::text,g.first_change_id::text",
        "g.family='inbox' AND EXISTS(SELECT FROM control.inbox i WHERE i.receipt_id=g.row_id "
        "AND i.state='processed' AND (i.channel<>'event' OR EXISTS("
        "SELECT FROM control.recovery_delivery_changes c WHERE c.change_id=g.first_change_id "
        "AND c.family='inbox' AND c.row_id=g.row_id AND c.terminal_receipt IS NOT NULL)))",
    ),
    _GapRule(
        "recovery_checkpoint_bound_gaps",
        "g.checkpoint_id::text",
        "EXISTS(SELECT FROM control.worker_checkpoints o WHERE o.checkpoint_id=g.checkpoint_id)",
    ),
    _GapRule("recovery_consent_health", "'capture_gap'", "true", "capture_gap"),
    _GapRule("recovery_file_floor_health", "'capture_gap'", "true", "capture_gap"),
    # The baseline holds the shortened periods. Without the row, a repeat of the operation
    # is a new one with its own record.
    _GapRule("recovery_retention_floor_operations", "g.operation_id::text", "g.local_gap"),
    _GapRule("recovery_file_staging_health", "'capture_gap'", "true", "capture_gap"),
    _GapRule("recovery_retention_enrollment", "g.record_kind", "true", "capture_gap"),
    # An unrecorded removal left no source row to replace its proof.
    _GapRule(
        "retention_health",
        "'capture_gap'",
        "NOT EXISTS(SELECT FROM control.recovery_retention_records r WHERE r.removal_gap)",
        "capture_gap",
    ),
    # The missing record explained a charge or a removal. The baseline holds the totals.
    _GapRule("retention_health", "'quota_metadata_gap'", "true", "quota_metadata_gap"),
    # The member stays blocked, and only a new live check with its own record permits it
    # again. A hold that is stronger than the row must first move into the row.
    _GapRule(
        "membership_observations",
        "g.agent_id::text",
        "g.blocked AND (NOT g.recovery_hold OR (g.revision>=g.recovery_hold_revision "
        "AND g.conflict_revision>=g.recovery_hold_conflict "
        "AND (g.recovery_hold_state<>'removed' OR g.state='removed') "
        "AND (g.revision>g.recovery_hold_revision OR g.state=g.recovery_hold_state "
        "OR g.conflict_revision=g.recovery_hold_revision)))",
        "recovery_gap",
        (
            "recovery_hold=false",
            "recovery_hold_revision=NULL",
            "recovery_hold_state=NULL",
            "recovery_hold_conflict=NULL",
            "recovery_hold_expires_at=NULL",
        ),
    ),
    # Only a revocation commits without its record. The slot stays revoked, and only a new
    # activation with its own record replaces it.
    _GapRule(
        "activation_slots",
        "g.slot,g.recovery_gap_change_id::text",
        "EXISTS(SELECT FROM control.definition_activations a "
        "WHERE a.activation_id=g.activation_id AND a.record->>'state'='revoked')",
        "recovery_gap",
        ("recovery_gap_change_id=NULL", "recovery_gap_body_sha256=NULL"),
    ),
)


def _selected(rule: _GapRule) -> str:
    return f"({rule.closable})" + ("" if rule.flag is None else f" AND g.{rule.flag}")


def closable_gaps(connection: Connection) -> ClosedGaps | None:
    """Name the exact gaps that the fenced state of this source can replace."""
    identities: list[list[str]] = []
    for rule in _RULES:
        rows = connection.execute(
            text(
                f"SELECT {rule.identity} FROM control.{rule.table} g "  # noqa: S608 -- fixed rules only.
                f"WHERE {_selected(rule)} LIMIT :limit"
            ),
            {"limit": MAX_CLOSED_GAPS + 1 - len(identities)},
        )
        identities.extend([rule.table, *map(str, row)] for row in rows)
        if len(identities) > MAX_CLOSED_GAPS:
            raise ServiceFault("epoch_gap_capacity_exceeded")
    if not identities:
        return None
    return ClosedGaps(
        count=len(identities),
        sha256=hashlib.sha256(GAP_DOMAIN + rfc8785.dumps(sorted(identities))).hexdigest(),
    )


def close_gaps(connection: Connection, signed: ClosedGaps | None) -> None:
    """Remove exactly the signed set; the caller holds the fence and one transaction.

    The gap tables refuse a change from every runtime and migration role. The caller
    must be the operator that also changes the profile pins.
    """
    if closable_gaps(connection) != signed:
        raise ServiceFault("epoch_gap_mismatch", 409)
    if signed is None:
        return
    closed = 0
    for rule in _RULES:
        statement = (
            f"DELETE FROM control.{rule.table} g"  # noqa: S608 -- fixed rules only.
            if rule.flag is None
            else f"UPDATE control.{rule.table} g SET "  # noqa: S608
            + ",".join((f"{rule.flag}=false", *rule.tied))
        )
        closed += connection.execute(text(f"{statement} WHERE {_selected(rule)}")).rowcount
    if closed != signed.count:
        raise ServiceFault("epoch_gap_mismatch", 409)
