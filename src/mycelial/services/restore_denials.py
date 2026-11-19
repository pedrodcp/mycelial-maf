"""Apply independently verified denials to passive quarantine without restoring grants.

The imported archive remains immutable. Separate current evidence and local
credential/lease invalidation affect an explicitly requested effective view.
Nothing here launches work, releases reservations, rehydrates content or creates
an ordinary service schema. Missing source completeness still blocks every scope.
"""

from __future__ import annotations

import copy
import hashlib
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_journal import (
    AuthorityRef,
    ClientProfile,
    SignedRecord,
    protected_json,
)
from mycelial.services.restore_journal import (
    ZERO_HASH,
    VerifiedRestoreEvidence,
    read_restore_evidence,
)
from mycelial.services.restore_quarantine import (
    MISSING_EVIDENCE_SCOPES,
    RestoreSettings,
    inspect_restore,
    open_restore_target,
)
from mycelial.services.settings import ServiceFault


def _initialize(
    connection: Connection, restore: str, profile: ClientProfile, profile_sha256: str, reader: str
) -> dict[str, Any]:
    """Pin a separate protected reader and retain local revocation before custody I/O."""
    connection.execute(
        text("""
        CREATE TABLE IF NOT EXISTS quarantine.recovery_state (
            restore_id uuid PRIMARY KEY REFERENCES quarantine.metadata(restore_id),
            profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
            stream_id uuid NOT NULL, epoch bigint NOT NULL CHECK(epoch>0),
            head_sequence bigint NOT NULL CHECK(head_sequence BETWEEN 0 AND 100000),
            head_hash varchar(64) NOT NULL CHECK(head_hash ~ '^[0-9a-f]{64}$'),
            checkpoint_revision bigint NOT NULL CHECK(checkpoint_revision>=0),
            checkpoint jsonb, revoked_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )
    """)
    )
    connection.execute(
        text("""
        CREATE TABLE IF NOT EXISTS quarantine.recovery_records (
            restore_id uuid NOT NULL REFERENCES quarantine.recovery_state(restore_id),
            sequence bigint NOT NULL CHECK(sequence BETWEEN 1 AND 100000),
            record_hash varchar(64) NOT NULL CHECK(record_hash ~ '^[0-9a-f]{64}$'),
            signed_record jsonb NOT NULL CHECK(jsonb_typeof(signed_record)='object'
                AND octet_length(signed_record::text)<=2097152),
            PRIMARY KEY(restore_id,sequence)
        )
    """)
    )
    connection.execute(
        text("REVOKE ALL ON quarantine.recovery_state,quarantine.recovery_records FROM PUBLIC")
    )
    quoted = connection.dialect.identifier_preparer.quote(reader)
    connection.exec_driver_sql(  # noqa: S608 -- independently configured identifier, dialect quoted.
        f"GRANT SELECT ON quarantine.recovery_state,quarantine.recovery_records TO {quoted}"
    )
    connection.execute(
        text("""
        INSERT INTO quarantine.recovery_state
        (restore_id,profile_sha256,stream_id,epoch,head_sequence,head_hash,checkpoint_revision)
        VALUES(:restore,:profile,:stream,:epoch,0,:hash,0) ON CONFLICT(restore_id) DO NOTHING
    """),
        {
            "restore": UUID(restore),
            "profile": profile_sha256,
            "stream": UUID(profile.streamId),
            "epoch": profile.epoch,
            "hash": ZERO_HASH,
        },
    )
    state = _state(connection, restore, lock=True)
    if (
        state["profile_sha256"] != profile_sha256
        or str(state["stream_id"]) != profile.streamId
        or state["epoch"] != profile.epoch
    ):
        # Epoch/profile changes need an explicit linked operator procedure. A new
        # profile cannot erase the accepted floor or substitute a different stream.
        raise ServiceFault("restore_journal_identity_mismatch", 403)
    return state


def _state(connection: Connection, restore: str, *, lock: bool = False) -> dict[str, Any]:
    query = (
        "SELECT * FROM quarantine.recovery_state WHERE restore_id=:restore FOR UPDATE"
        if lock
        else "SELECT * FROM quarantine.recovery_state WHERE restore_id=:restore"
    )
    return dict(connection.execute(text(query), {"restore": UUID(restore)}).mappings().one())


def _persist(connection: Connection, restore: str, evidence: VerifiedRestoreEvidence) -> None:
    """Advance an accepted prefix monotonically; never replace an imported record."""
    prior = _state(connection, restore, lock=True)
    checkpoint = evidence.checkpoint
    previous_sequence = int(prior["head_sequence"])
    if (
        evidence.profile_sha256 != prior["profile_sha256"]
        or checkpoint.streamId != str(prior["stream_id"])
        or checkpoint.epoch != prior["epoch"]
        or checkpoint.headSequence < previous_sequence
        or len(evidence.records) != checkpoint.headSequence
        or checkpoint.checkpointRevision < prior["checkpoint_revision"]
        or (
            previous_sequence > 0
            and evidence.records[previous_sequence - 1].recordHash != prior["head_hash"]
        )
    ):
        raise ServiceFault("restore_journal_rollback", 403)
    started = time.monotonic()
    new_records = evidence.records[previous_sequence:]
    for offset in range(0, len(new_records), 64):
        if time.monotonic() - started >= 120:
            raise ServiceFault("restore_journal_limit")
        connection.execute(
            text("""
            INSERT INTO quarantine.recovery_records VALUES
            (:restore,:sequence,:hash,CAST(:record AS jsonb))
        """),
            [
                {
                    "restore": UUID(restore),
                    "sequence": signed.record.sequence,
                    "hash": signed.recordHash,
                    "record": signed.model_dump_json(),
                }
                for signed in new_records[offset : offset + 64]
            ],
        )
    connection.execute(
        text("""
        UPDATE quarantine.recovery_state SET head_sequence=:sequence,head_hash=:hash,
            checkpoint_revision=:revision,checkpoint=CAST(:checkpoint AS jsonb)
        WHERE restore_id=:restore
    """),
        {
            "restore": UUID(restore),
            "sequence": checkpoint.headSequence,
            "hash": checkpoint.headHash,
            "revision": checkpoint.checkpointRevision,
            "checkpoint": checkpoint.model_dump_json(),
        },
    )


def _report(connection: Connection, restore: str) -> dict[str, Any]:
    state = _state(connection, restore)
    counts: dict[str, int] = dict(
        connection.execute(
            text("""
        SELECT signed_record->'record'->'data'->>'kind',count(*)
        FROM quarantine.recovery_records WHERE restore_id=:restore
        AND signed_record->'record'->>'phase'='commit' GROUP BY 1
    """),
            {"restore": UUID(restore)},
        ).all()
    )
    sessions = connection.execute(
        text("""
        SELECT count(*) FROM quarantine.control_records WHERE restore_id=:restore
        AND family='worker_jobs' AND
        (record->>'session_active'='true' OR record->'session'->>'state'='active')
    """),
        {"restore": UUID(restore)},
    ).scalar_one()
    coordinators = connection.execute(
        text("""
        SELECT count(*) FROM quarantine.control_records WHERE restore_id=:restore
        AND family='coordinator' AND record->>'holder' IS NOT NULL
    """),
        {"restore": UUID(restore)},
    ).scalar_one()
    expired_approvals = connection.execute(
        text("""
        SELECT count(*) FROM quarantine.control_records c
        JOIN quarantine.recovery_state s USING(restore_id)
        WHERE c.restore_id=:restore AND c.family='approvals'
        AND c.record->'record'->>'state' IN ('pending','granted')
        AND (c.record->'record'->>'expiresAt' IS NULL
             OR (c.record->'record'->>'expiresAt')::timestamptz>s.revoked_at)
    """),
        {"restore": UUID(restore)},
    ).scalar_one()
    expired_allocations = connection.execute(
        text("""
        SELECT count(*) FROM quarantine.control_records c
        JOIN quarantine.recovery_state s USING(restore_id)
        WHERE c.restore_id=:restore AND c.family='request_allocations'
        AND (c.record->'record'->>'expiresAt' IS NULL
             OR (c.record->'record'->>'expiresAt')::timestamptz>s.revoked_at)
    """),
        {"restore": UUID(restore)},
    ).scalar_one()
    return {
        "restoreId": restore,
        "state": "quarantined",
        "ready": False,
        "dispatchAllowed": False,
        "egressAllowed": False,
        "payloadsUnavailable": True,
        "missingEvidenceScopes": list(MISSING_EVIDENCE_SCOPES),
        "acceptedHeadSequence": state["head_sequence"],
        "acceptedHeadHash": state["head_hash"],
        "checkpointRevision": state["checkpoint_revision"],
        "appliedRevocations": counts.get("identity_revoked", 0),
        "appliedFences": counts.get("coordinator_fenced", 0),
        "appliedDeletionObligations": counts.get("content_expiry_obligated", 0),
        "appliedDeletionRemovals": counts.get("content_local_removed", 0),
        "appliedOriginalFloors": counts.get("original_retention_floor", 0),
        "appliedCheckpointRemovals": counts.get("worker_checkpoint_state_removed", 0),
        "appliedMembershipChanges": counts.get("membership_changed", 0),
        "expiredApprovals": expired_approvals,
        "expiredAllocations": expired_allocations,
        "revokedSessions": sessions,
        "revokedCoordinatorClaims": coordinators,
    }


def apply_restore_denials(settings: RestoreSettings, *, journal_profile: Path) -> dict[str, Any]:
    """Apply a fresh authenticated prefix; missing completeness never becomes permission.

    Source custody I/O occurs with no open target transaction. Local invalidation
    is durable even when custody cannot be queried. Existing accepted evidence is
    retained on failure, and raw archive DTOs are never rewritten.
    """
    try:
        profile = ClientProfile.model_validate(protected_json(journal_profile, 65536))
        authority = AuthorityRef(
            kind=settings.backup.authority_kind, id=settings.backup.authority_id
        )
        if profile.authorityRef != authority:
            raise ServiceFault("restore_journal_identity_mismatch", 403)
        profile_hash = hashlib.sha256(rfc8785.dumps(profile.model_dump())).hexdigest()
        with open_restore_target(settings, write=True) as (connection, metadata):
            prior = _initialize(
                connection,
                metadata.restore_id,
                profile,
                profile_hash,
                settings.reader_database.role,
            )
        evidence = read_restore_evidence(
            journal_profile,
            authority,
            minimum_head_sequence=int(prior["head_sequence"]),
            minimum_head_hash=str(prior["head_hash"]),
            minimum_checkpoint_revision=int(prior["checkpoint_revision"]),
        )
        if evidence.profile_sha256 != profile_hash:
            raise ServiceFault("restore_journal_identity_mismatch", 403)
        with open_restore_target(settings, write=True) as (connection, metadata):
            _persist(connection, metadata.restore_id, evidence)
            return _report(connection, metadata.restore_id)
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_denials_unavailable") from None


def inspect_restore_denials(
    settings: RestoreSettings, *, limit: int = 25, cursor: str | None = None
) -> dict[str, Any]:
    """Inspect one bounded page of verified committed evidence with reader credentials."""
    if (
        type(limit) is not int
        or not 1 <= limit <= 64
        or (
            cursor is not None
            and (not cursor.isascii() or not cursor.isdecimal() or len(cursor) > 10)
        )
    ):
        raise ServiceFault("invalid_restore_inspection", 400)
    after = int(cursor) if cursor else 0
    if after > 100000:
        raise ServiceFault("invalid_restore_cursor", 400)
    try:
        with open_restore_target(settings) as (connection, metadata):
            records = (
                connection.execute(
                    text("""
                SELECT sequence,signed_record FROM quarantine.recovery_records
                WHERE restore_id=:restore AND sequence>:after
                AND signed_record->'record'->>'phase'='commit' ORDER BY sequence LIMIT :limit
            """),
                    {"restore": UUID(metadata.restore_id), "after": after, "limit": limit + 1},
                )
                .mappings()
                .all()
            )
            result: dict[str, Any] = {
                "items": [
                    SignedRecord.model_validate(row["signed_record"]).model_dump(mode="json")
                    for row in records[:limit]
                ]
            }
            if len(records) > limit:
                result["nextCursor"] = str(records[limit - 1]["sequence"])
            if len(rfc8785.dumps(result)) > 1048576:
                raise ServiceFault("restore_inspection_limit")
            return result
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_denials_unavailable") from None


# Committed evidence kinds that the effective view projects onto restored rows.
_PROJECTED_KINDS = (
    "content_expiry_obligated",
    "content_local_removed",
    "worker_checkpoint_state_removed",
    "identity_revoked",
    "membership_changed",
)


def _committed_evidence(connection: Connection, restore: str) -> list[dict[str, Any]]:
    """Return verified committed capsules of the projected kinds in journal order.

    Rows were authenticated and joined by ``apply_restore_denials``; the accepted
    prefix is bounded by MAX_RECORDS, so this read is bounded as well.
    """
    return [
        dict(value)
        for value in connection.execute(
            text("""
            SELECT signed_record->'record'->'data' FROM quarantine.recovery_records
            WHERE restore_id=:restore AND signed_record->'record'->>'phase'='commit'
            AND signed_record->'record'->'data'->>'kind' = ANY(:kinds)
            ORDER BY sequence
        """),
            {"restore": UUID(restore), "kinds": list(_PROJECTED_KINDS)},
        ).scalars()
    ]


def _earliest(current: Any, bound: datetime) -> str:
    """Return the earlier of an archived instant and a bound, never extending it."""
    if current in (None, "infinity"):
        return bound.isoformat()
    if current == "-infinity":
        return str(current)
    return min(datetime.fromisoformat(str(current)), bound).isoformat()


@dataclass(frozen=True)
class _EvidenceIndex:
    """Index current committed evidence once per read, not once per restored row."""

    deletion_bounds: dict[str, datetime]
    revoked_issuers: frozenset[str]
    revoked_clients: frozenset[tuple[str, str]]
    narrowed_memberships: dict[str, dict[str, Any]]


# Restored families whose projection depends on current committed evidence.
_EVIDENCE_FAMILIES = frozenset(
    {"retained_contents", "worker_checkpoints", "principals", "memberships"}
)
# Membership states a current change may impose: they only remove authority.
_NARROWING_MEMBERSHIP = frozenset({"suspended", "removed"})


def _index(evidence: list[dict[str, Any]]) -> _EvidenceIndex:
    """Build bounded lookups from verified capsules in journal order."""
    bounds: dict[str, datetime] = {}
    issuers: set[str] = set()
    clients: set[tuple[str, str]] = set()
    latest: dict[str, dict[str, Any]] = {}
    for data in evidence:
        kind = data["kind"]
        if kind in {
            "content_expiry_obligated",
            "content_local_removed",
            "worker_checkpoint_state_removed",
        }:
            key = (
                data["checkpointId"]
                if kind == "worker_checkpoint_state_removed"
                else data["contentId"]
            )
            value = (
                data["effectiveDeleteBy"]
                if kind == "content_expiry_obligated"
                else data["deleteBy"]
            )
            instant = datetime.fromisoformat(value)
            bounds[key] = min(bounds.get(key, instant), instant)
        elif kind == "identity_revoked":
            if data["referenceKind"] == "issuer":
                issuers.add(data["issuer"])
            elif data["referenceKind"] == "client":
                clients.add((data["issuer"], data["reference"]))
        elif kind == "membership_changed":
            agent = data["agentId"]
            if agent not in latest or data["afterRevision"] > latest[agent]["afterRevision"]:
                latest[agent] = data
    # Only a latest change that removes authority is projected; a later approval
    # never widens an archived suspended or removed membership in this view.
    narrowed = {
        agent: data for agent, data in latest.items() if data["afterState"] in _NARROWING_MEMBERSHIP
    }
    return _EvidenceIndex(bounds, frozenset(issuers), frozenset(clients), narrowed)


def _project(family: str, record: dict[str, Any], revoked: datetime, index: _EvidenceIndex) -> None:
    """Apply current denials and expire restored authority on one archived row.

    Every change only narrows authority and spent state (consumed approvals,
    claimed allocations, charged units, held reservations) is preserved. Lifetimes
    are shortened, never extended. A missing approval, allocation, session or lease
    lifetime means "until ended", so it ends at local revocation; a NULL disclosure
    window means no authority was held, so it stays NULL. The view does not advance
    record revisions: it is a projection, not a new source transition. Revocation
    is not stopping evidence.
    """
    if family in {"worker_jobs", "worker_history"}:
        if "session_active" in record:
            record["session_active"] = False
        session = record.get("session")
        if isinstance(session, dict):
            session.update(state="revoked", revokedAt=revoked.isoformat())
            if session.get("expiresAt") is not None:
                session["expiresAt"] = _earliest(session["expiresAt"], revoked)
    elif family == "coordinator":
        record["holder"] = None
        record["expires_at"] = _earliest(record.get("expires_at"), revoked)
    elif family == "approvals":
        # A restored grant is not live authority: it expires at local revocation.
        body = record.get("record")
        if isinstance(body, dict):
            if body.get("state") in {"pending", "granted"}:
                body["state"] = "expired"
            body["expiresAt"] = _earliest(body.get("expiresAt"), revoked)
    elif family == "request_allocations":
        # Claims, charged units and held reservations stay; only the lifetime ends.
        body = record.get("record")
        if isinstance(body, dict):
            body["expiresAt"] = _earliest(body.get("expiresAt"), revoked)
    elif family == "disclosure_decisions":
        # A NULL window held no authority; it is left NULL rather than invented.
        for field in ("expires_at", "authority_ends_at"):
            if record.get(field) is not None:
                record[field] = _earliest(record[field], revoked)
    elif family in {"retained_contents", "worker_checkpoints"}:
        key = str(record.get("content_id") or record.get("checkpoint_id"))
        bound = index.deletion_bounds.get(key)
        if bound is not None and "delete_by" in record:
            record["delete_by"] = _earliest(record["delete_by"], bound)
    elif family == "principals":
        issuer = record.get("issuer")
        if issuer in index.revoked_issuers or (issuer, record.get("client_id")) in (
            index.revoked_clients
        ):
            record["enabled"] = False
    elif family == "memberships":
        change = index.narrowed_memberships.get(str(record.get("agent_id")))
        if change is not None and change["afterRevision"] > int(record.get("revision") or 0):
            record["state"], record["revision"] = change["afterState"], change["afterRevision"]
            body = record.get("record")
            if isinstance(body, dict):
                body.update(state=change["afterState"], revision=change["afterRevision"])


def inspect_effective_restore(
    settings: RestoreSettings, family: str, *, limit: int = 25, cursor: str | None = None
) -> dict[str, Any]:
    """Project current denials and expired restored authority onto archived rows.

    Old worker sessions and coordinator claims are revoked; restored approvals,
    allocations and disclosure grants expire at the local revocation instant;
    current deletion, identity-revocation and membership evidence narrows the
    affected rows. This read-only view never changes the job lifecycle, cumulative
    accounting, approval consumption or action claims, and grants no fresh work.
    Current independent denials remain separately inspectable with provenance.
    """
    result = inspect_restore(settings, family, limit=limit, cursor=cursor)
    try:
        with open_restore_target(settings) as (connection, metadata):
            revoked = _state(connection, metadata.restore_id)["revoked_at"].astimezone(UTC)
            # Only these families read current evidence; others skip the scan.
            index = (
                _index(_committed_evidence(connection, metadata.restore_id))
                if family in _EVIDENCE_FAMILIES
                else _index([])
            )
        items = copy.deepcopy(result["items"])
        for record in items:
            _project(family, record, revoked, index)
        return {**result, "items": items}
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError, ValidationError:
        raise ServiceFault("restore_denials_unavailable") from None
