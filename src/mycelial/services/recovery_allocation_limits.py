"""Publish stricter source limits while preserving the immutable first claim."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.control_backup_v29 import LIMITS
from mycelial.services.recovery_accounting import _profile
from mycelial.services.recovery_allocation_limit_types import (
    AllocationLimitsState,
    allocation_limits_change_id,
    validate_allocation_limits_change,
)
from mycelial.services.recovery_journal import AllocationClaimedCapsule, AppendReceipt, canonical
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.allocations import AllocationStore
    from mycelial.services.store import ControlStore


def limits_snapshot(limits: dict[str, Any]) -> dict[str, int]:
    """Retain only numeric limits from the full local profile."""
    return {name: int(limits[name]) for name in LIMITS}


def latest_allocation_limits(
    store: ControlStore, connection: Connection, allocation: UUID
) -> AllocationLimitsState | None:
    """Check publication and return the latest authenticated numerical revision."""
    accounting = store.accounting
    accounting.require(connection, "request_allocations", allocation)
    key = connection.execute(
        text("""
            SELECT change_id FROM control.recovery_accounting_changes
            WHERE family='request_allocations' AND subject=:allocation
            ORDER BY ordinal DESC LIMIT 1
        """),
        {"allocation": allocation},
    ).scalar_one_or_none()
    if key is None:
        return None
    proof = accounting._load(connection, key)
    if proof is None or proof[1].terminal is None:
        raise ServiceFault("journal_capture_pending")
    state = proof[1].capsule.after
    if not isinstance(state, AllocationLimitsState) or state.allocationId != str(allocation):
        raise ServiceFault("journal_capture_pending")
    return state


def tighten_allocation_limits(
    allocations: AllocationStore,
    connection: Connection,
    row: dict[str, Any],
    limits: dict[str, Any],
    first_claim: AllocationClaimedCapsule,
    claim_terminal: AppendReceipt,
) -> UUID:
    """Commit the narrower record and its immutable relay together."""
    from mycelial.services.recovery_allocation_observation import _observation

    store = allocations.store
    accounting = store.accounting
    record = row["record"]
    allocation = row["allocation_id"]
    prior = latest_allocation_limits(store, connection, allocation)
    if (
        store.settings.recovery_accounting_journal_profile is None
        or not row["reservation_held"]
        or record["state"] != "claimed"
    ):
        raise ServiceFault("accounting_claim_reconciliation_required", 409)
    phase: Literal["claimed", "accepted"] = "claimed"
    anchor = claim_terminal.recordHash
    expected_revision = first_claim.afterAllocationRevision
    expected_hash = first_claim.afterRecordSha256
    if record["acceptanceObservation"]["state"] == "accepted":
        accepted = _observation(connection, allocation)
        if accepted is None or accepted.terminal is None or not row["continuation_open"]:
            raise ServiceFault("accounting_claim_reconciliation_required", 409)
        phase = "accepted"
        anchor = accepted.terminal.recordHash
        expected_revision = accepted.capsule.afterAllocationRevision
        expected_hash = accepted.capsule.afterRecordSha256
    if prior is not None and prior.anchorRecordHash == anchor:
        expected_revision = prior.revision
        expected_hash = prior.recordSha256
    current_hash = hashlib.sha256(rfc8785.dumps(record)).hexdigest()
    if (record["revision"], current_hash) != (expected_revision, expected_hash):
        raise ServiceFault("accounting_plan_stale", 409)
    before = AllocationLimitsState(
        allocationId=str(allocation),
        goalId=str(row["goal_id"]),
        bindingSha256=row["binding_sha256"],
        claimedByAgentId=record["claimedByAgentId"],
        claimedAt=record["claimedAt"],
        expiresAt=record["expiresAt"],
        minimumRequestsUsed=first_claim.minimumRequestsUsed,
        phase=phase,
        anchorRecordHash=anchor,
        revision=record["revision"],
        recordSha256=current_hash,
        numericLimits=limits_snapshot(record["inheritedLimits"]),
    )
    updated = {**record, "revision": record["revision"] + 1, "inheritedLimits": limits}
    after = AllocationLimitsState.model_validate(
        {
            **before.model_dump(),
            "revision": updated["revision"],
            "recordSha256": hashlib.sha256(rfc8785.dumps(updated)).hexdigest(),
            "numericLimits": limits_snapshot(limits),
        }
    )
    validate_allocation_limits_change(before, after)
    key = allocation_limits_change_id(str(allocation), before.revision)
    profile = accounting._profile(connection).value
    original_profile = _profile(store, connection).value
    if (
        profile.authorityRef,
        profile.streamId,
        profile.epoch,
        profile.serviceId,
        profile.keyId,
    ) != (
        original_profile.authorityRef,
        original_profile.streamId,
        original_profile.epoch,
        original_profile.serviceId,
        original_profile.keyId,
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    prepared = accounting.prepare(
        connection,
        "allocation_limits_tighten",
        allocation,
        key,
        before,
        request_sha256=hashlib.sha256(canonical(after)).hexdigest(),
    )
    if prepared is None:
        raise ServiceFault("journal_profile_required")
    row["record"] = updated
    allocations._save(connection, row)
    accounting.save(connection, prepared, after)
    return key
