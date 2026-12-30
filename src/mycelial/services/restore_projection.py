"""Materialize authenticated baseline inputs in passive quarantine storage.

The original archive is immutable. Projection tables carry their own baseline
and journal provenance, retain unsupported signed transitions in recovery_records,
and cannot become an ordinary service schema or a grant to execute work.
"""

from __future__ import annotations

import copy
import hashlib
import re
import time
from datetime import UTC
from pathlib import Path
from typing import Any
from uuid import UUID

import rfc8785
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_journal import (
    MAX_HISTORY_RECORDS,
    ActionChangeCapsule,
    DeliveryChangeCapsule,
    FenceCapsule,
    IdentityRevokedCapsule,
    MembershipChangedCapsule,
    WorkerCheckpointCreatedCapsule,
    WorkerCheckpointQuarantinedCapsule,
    WorkerCheckpointStateRemovedCapsule,
)
from mycelial.services.restore_action_change_projection import ActionChangeReplay
from mycelial.services.restore_action_projection import ACTION_CAPSULE_TYPES, ActionReplay
from mycelial.services.restore_allocation_projection import (
    AllocationReplay,
    allocation_subject,
    goal_state,
)
from mycelial.services.restore_authority_projection import (
    AUTHORITY_CAPSULE_TYPES,
    AuthorityReplay,
)
from mycelial.services.restore_checkpoint_projection import CheckpointReplay
from mycelial.services.restore_child_projection import CHILD_CAPSULE_TYPES, ChildReplay
from mycelial.services.restore_delivery_projection import DeliveryReplay
from mycelial.services.restore_denials import (
    _persist,
    apply_restore_denials,
    revoke_restored_credentials,
)
from mycelial.services.restore_membership_projection import MembershipReplay
from mycelial.services.restore_plan_projection import PlanReplay
from mycelial.services.restore_quarantine import (
    MISSING_EVIDENCE_SCOPES,
    RestoreSettings,
    open_restore_target,
)
from mycelial.services.restore_quota_projection import QuotaReplay, quota_total
from mycelial.services.restore_records import SUPPORTED_FAMILIES, validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot, read_recovery_snapshot
from mycelial.services.restore_retention_projection import RETENTION_CAPSULE_TYPES, RetentionReplay
from mycelial.services.restore_session_projection import SessionReplay, replays_session
from mycelial.services.restore_storage_projection import StorageHolds
from mycelial.services.settings import ServiceFault

_DIGEST = r"^[0-9a-f]{64}$"
_ROOT_DOMAIN = b"mycelial.restore.projection.v1\x00"
MAX_PROJECTION_ROWS = 100000
MAX_PROJECTION_BYTES = 128 * 1024 * 1024


class _Projection(BaseModel):
    """Validate persisted provenance independently of source authority or readiness."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    baseline_hash: str = Field(pattern=_DIGEST)
    baseline_head_sequence: int = Field(ge=0, le=MAX_HISTORY_RECORDS)
    head_sequence: int = Field(ge=0, le=MAX_HISTORY_RECORDS)
    head_hash: str = Field(pattern=_DIGEST)
    checkpoint_revision: int = Field(ge=0, le=9007199254740991)
    projection_root: str = Field(pattern=_DIGEST)
    projected_records: int = Field(ge=1, le=MAX_PROJECTION_ROWS)
    deferred_transitions: int = Field(ge=0, le=MAX_HISTORY_RECORDS)
    pending_at_baseline: int = Field(ge=0, le=MAX_HISTORY_RECORDS)
    unresolved_count: int = Field(ge=0, le=MAX_HISTORY_RECORDS)
    latest_head_sequence: int = Field(ge=0, le=MAX_HISTORY_RECORDS)
    latest_head_hash: str = Field(pattern=_DIGEST)


def _create_projection(connection: Connection, reader: str) -> None:
    """Give only the separately configured reader SELECT access to passive records."""
    connection.execute(
        text(f"""
        CREATE TABLE IF NOT EXISTS quarantine.projection_state (
            restore_id uuid PRIMARY KEY REFERENCES quarantine.recovery_state(restore_id),
            baseline_hash varchar(64) NOT NULL CHECK(baseline_hash ~ '^[0-9a-f]{{64}}$'),
            baseline_head_sequence bigint NOT NULL
                CHECK(baseline_head_sequence BETWEEN 0 AND {MAX_HISTORY_RECORDS}),
            head_sequence bigint NOT NULL CHECK(head_sequence BETWEEN 0 AND {MAX_HISTORY_RECORDS}),
            head_hash varchar(64) NOT NULL CHECK(head_hash ~ '^[0-9a-f]{{64}}$'),
            checkpoint_revision bigint NOT NULL CHECK(checkpoint_revision>=0),
            projection_root varchar(64) NOT NULL CHECK(projection_root ~ '^[0-9a-f]{{64}}$'),
            projected_records bigint NOT NULL
                CHECK(projected_records BETWEEN 1 AND {MAX_PROJECTION_ROWS}),
            deferred_transitions bigint NOT NULL
                CHECK(deferred_transitions BETWEEN 0 AND {MAX_HISTORY_RECORDS}),
            pending_at_baseline bigint NOT NULL
                CHECK(pending_at_baseline BETWEEN 0 AND {MAX_HISTORY_RECORDS}),
            unresolved_count bigint NOT NULL
                CHECK(unresolved_count BETWEEN 0 AND {MAX_HISTORY_RECORDS})
        )
    """)
    )
    connection.execute(
        text(f"""
        CREATE TABLE IF NOT EXISTS quarantine.projection_records (
            restore_id uuid NOT NULL REFERENCES quarantine.projection_state(restore_id)
                DEFERRABLE INITIALLY DEFERRED,
            ordinal bigint NOT NULL CHECK(ordinal BETWEEN 1 AND {MAX_PROJECTION_ROWS}),
            family text NOT NULL, record jsonb NOT NULL CHECK(jsonb_typeof(record)='object'
                AND octet_length(record::text)<=2097152),
            PRIMARY KEY(restore_id,ordinal)
        )
    """)
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS quarantine_projection_family "
            "ON quarantine.projection_records(restore_id,family,ordinal)"
        )
    )
    connection.execute(
        text("REVOKE ALL ON quarantine.projection_state,quarantine.projection_records FROM PUBLIC")
    )
    quoted = connection.dialect.identifier_preparer.quote(reader)
    connection.exec_driver_sql(  # noqa: S608 -- protected operator identifier, dialect quoted.
        f"GRANT SELECT ON quarantine.projection_state,quarantine.projection_records TO {quoted}"
    )


def _store_projection(
    connection: Connection,
    restore: str,
    snapshot: RecoverySnapshot,
    reader: str,
    retention: RetentionReplay,
    memberships: MembershipReplay,
    allocations: AllocationReplay,
    actions: ActionReplay,
    checkpoints: CheckpointReplay,
    sessions: SessionReplay,
    deliveries: DeliveryReplay,
    storage: StorageHolds,
    authority: AuthorityReplay,
    quotas: QuotaReplay,
    changes: ActionChangeReplay,
    children: ChildReplay,
    plans: PlanReplay,
) -> None:
    """Publish rows, their root and the accepted prefix in the caller's one transaction."""
    started = time.monotonic()
    _create_projection(connection, reader)
    identifier = UUID(restore)
    baseline = snapshot.baseline.baseline
    previous = connection.execute(
        text("SELECT baseline_hash FROM quarantine.projection_state WHERE restore_id=:restore"),
        {"restore": identifier},
    ).scalar_one_or_none()
    if previous is not None and previous != baseline.file_sha256:
        raise ServiceFault("restore_baseline_mismatch", 409)
    revoked = (
        connection.execute(
            text("SELECT revoked_at FROM quarantine.recovery_state WHERE restore_id=:restore"),
            {"restore": identifier},
        )
        .scalar_one()
        .astimezone(UTC)
    )
    connection.execute(
        text("DELETE FROM quarantine.projection_records WHERE restore_id=:restore"),
        {"restore": identifier},
    )
    fences: list[FenceCapsule] = []
    revocations: dict[tuple[str, str, str], dict[str, Any]] = {}
    deferred = 0
    for signed in snapshot.suffix:
        if signed.record.phase != "commit":
            continue
        capsule = signed.record.data
        if isinstance(capsule, FenceCapsule):
            fences.append(capsule)
        elif isinstance(capsule, IdentityRevokedCapsule):
            revocations[capsule.issuer, capsule.referenceKind, capsule.reference] = {
                "issuer": capsule.issuer,
                "kind": capsule.referenceKind,
                "reference": capsule.reference,
                # The capsule binds the irreversible denial but carries no
                # source SQL clock. A local observation time is not its history.
                "recorded_at": None,
            }
        elif (
            allocation_subject(capsule) is not None
            or quota_total(capsule) is not None
            or goal_state(capsule) is not None
            or replays_session(capsule)
            or isinstance(
                capsule,
                (
                    *RETENTION_CAPSULE_TYPES,
                    *ACTION_CAPSULE_TYPES,
                    ActionChangeCapsule,
                    DeliveryChangeCapsule,
                    *CHILD_CAPSULE_TYPES,
                    *AUTHORITY_CAPSULE_TYPES,
                    MembershipChangedCapsule,
                    WorkerCheckpointCreatedCapsule,
                    WorkerCheckpointStateRemovedCapsule,
                    WorkerCheckpointQuarantinedCapsule,
                ),
            )
        ):
            continue  # The separate reducer joins full history, clocks and lineage.
        else:
            deferred += 1
    root = hashlib.sha256(_ROOT_DOMAIN)
    count, output_bytes, coordinators = 0, 0, 0

    def emit(family: str, record: dict[str, Any]) -> None:
        """Bound every sanitized row and the full materialized replacement before SQL."""
        nonlocal count, output_bytes
        record = storage.project(family, record)
        if time.monotonic() - started >= 300 or count >= MAX_PROJECTION_ROWS:
            raise ServiceFault("restore_projection_limit")
        revoke_restored_credentials(family, record, revoked)
        record = validate_control_record(family, record)
        frame = rfc8785.dumps({"family": family, "record": record}) + b"\n"
        output_bytes += len(frame)
        if len(frame) > 1048576 or output_bytes > MAX_PROJECTION_BYTES:
            raise ServiceFault("restore_projection_limit")
        count += 1
        root.update(frame)
        connection.execute(
            text("""
            INSERT INTO quarantine.projection_records VALUES
            (:restore,:ordinal,:family,CAST(:record AS jsonb))
        """),
            {
                "restore": identifier,
                "ordinal": count,
                "family": family,
                "record": rfc8785.dumps(record).decode(),
            },
        )

    for family, source in baseline.iter_records():
        record = copy.deepcopy(source)
        if family == "coordinator":
            coordinators += 1
            for fence in fences:
                generation = record.get("generation")
                if generation == fence.afterGeneration and record.get("holder") == fence.holderId:
                    # Its SQL committed before the baseline and only its durable
                    # terminal followed the cut. Applying the delta twice is wrong.
                    continue
                if type(generation) is not int or generation != fence.beforeGeneration:
                    raise ServiceFault("restore_projection_conflict", 409)
                record.update(generation=fence.afterGeneration, holder=fence.holderId)
        elif family == "identity_revocations":
            # Preserve the original known clock rather than replacing a denial
            # already present at the baseline with a later or invented clock.
            revocations.pop((record["issuer"], record["kind"], record["reference"]), None)
        record = actions.project(family, changes.project(family, record))
        record = sessions.project(family, children.project(family, record))
        record = deliveries.project(family, checkpoints.project(family, record))
        record = plans.project(family, record)
        emit(
            family,
            retention.project(
                family,
                memberships.project(
                    family,
                    allocations.project(
                        family, authority.project(family, quotas.project(family, record))
                    ),
                ),
            ),
        )
    for identity in sorted(revocations):
        emit("identity_revocations", revocations[identity])
    for family, record in quotas.additions():
        emit(family, record)
    for family, record in authority.additions():
        emit(family, record)
    for family, record in retention.additions():
        emit(family, record)
    for family, record in allocations.additions():
        emit(family, record)
    for family, record in changes.additions(actions):
        emit(family, record)
    for family, record in actions.additions():
        emit(family, record)
    for family, record in children.additions():
        emit(family, record)
    for family, record in checkpoints.additions():
        emit(family, sessions.project(family, record))
    for family, record in sessions.additions():
        emit(family, checkpoints.project(family, record))
    for family, record in deliveries.additions():
        emit(family, record)
    for family, record in plans.additions():
        emit(family, record)
    deferred += (
        retention.deferred_count
        + memberships.deferred_count
        + authority.deferred_count
        + allocations.deferred_count
        + changes.deferred_count
        + children.deferred_count
        + sessions.deferred_count
        + plans.deferred_count
    )
    if fences and coordinators != 1:
        raise ServiceFault("restore_projection_conflict", 409)
    checkpoint = snapshot.journal.checkpoint
    connection.execute(
        text("""
        INSERT INTO quarantine.projection_state VALUES
        (:restore,:baseline,:cut,:sequence,:hash,:revision,:root,:records,:deferred,:pending,:unresolved)
        ON CONFLICT(restore_id) DO UPDATE SET head_sequence=excluded.head_sequence,
            head_hash=excluded.head_hash,checkpoint_revision=excluded.checkpoint_revision,
            projection_root=excluded.projection_root,projected_records=excluded.projected_records,
            deferred_transitions=excluded.deferred_transitions,
            pending_at_baseline=excluded.pending_at_baseline,unresolved_count=excluded.unresolved_count
    """),
        {
            "restore": identifier,
            "baseline": baseline.file_sha256,
            "cut": baseline.manifest.headSequence,
            "sequence": checkpoint.headSequence,
            "hash": checkpoint.headHash,
            "revision": checkpoint.checkpointRevision,
            "root": root.hexdigest(),
            "records": count,
            "deferred": deferred,
            "pending": len(snapshot.pending_at_baseline),
            "unresolved": len(snapshot.pending_now),
        },
    )


def _report(restore: str, state: _Projection) -> dict[str, Any]:
    return {
        "restoreId": restore,
        "baselineHash": state.baseline_hash,
        "baselineHeadSequence": state.baseline_head_sequence,
        "acceptedHeadSequence": state.head_sequence,
        "acceptedHeadHash": state.head_hash,
        "checkpointRevision": state.checkpoint_revision,
        "projectionRoot": state.projection_root,
        "projectedRecords": state.projected_records,
        "deferredTransitions": state.deferred_transitions,
        "pendingAtBaseline": state.pending_at_baseline,
        "unresolvedCount": state.unresolved_count,
        "matchesAcceptedJournalHead": (
            state.head_sequence == state.latest_head_sequence
            and state.head_hash == state.latest_head_hash
        ),
        "state": "quarantined",
        "ready": False,
        "dispatchAllowed": False,
        "egressAllowed": False,
        "payloadsUnavailable": True,
        "projectionComplete": False,
        "missingEvidenceScopes": list(MISSING_EVIDENCE_SCOPES),
    }


def apply_restore_snapshot(
    settings: RestoreSettings, *, journal_profile: Path, directory: Path
) -> dict[str, Any]:
    """Fetch current evidence outside SQL, then atomically stage a conservative projection.

    Durable local invalidation and accepted-floor checks use the existing denial
    owner. Failed acquisition leaves those denials and any earlier projection
    intact. Unsupported terminal types stay retained in recovery_records and are
    counted as deferred; they never silently become a complete latest state.
    """
    prior = apply_restore_denials(settings, journal_profile=journal_profile)
    snapshot = read_recovery_snapshot(
        journal_profile,
        directory,
        minimum_head_sequence=prior["acceptedHeadSequence"],
        minimum_head_hash=prior["acceptedHeadHash"],
        minimum_checkpoint_revision=prior["checkpointRevision"],
    )
    try:
        retention = RetentionReplay(snapshot)
        memberships = MembershipReplay(snapshot)
        allocations = AllocationReplay(snapshot)
        actions = ActionReplay(snapshot)
        changes = ActionChangeReplay(snapshot)
        authority = AuthorityReplay(snapshot)
        storage = StorageHolds(snapshot)
        quotas = QuotaReplay(snapshot, storage)
        checkpoints = CheckpointReplay(snapshot, storage)
        sessions = SessionReplay(snapshot, storage)
        deliveries = DeliveryReplay(snapshot)
        children = ChildReplay(snapshot)
        plans = PlanReplay(snapshot)
        storage.finish()
        with open_restore_target(settings, write=True) as (connection, metadata):
            # Reuse the owning durable prefix/floor guard; a projection must not
            # create an independent or weaker path for accepting journal state.
            _persist(connection, metadata.restore_id, snapshot.journal)
            _store_projection(
                connection,
                metadata.restore_id,
                snapshot,
                settings.reader_database.role,
                retention,
                memberships,
                allocations,
                actions,
                checkpoints,
                sessions,
                deliveries,
                storage,
                authority,
                quotas,
                changes,
                children,
                plans,
            )
        return restore_projection_status(settings)
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError, ValidationError:
        raise ServiceFault("restore_projection_unavailable") from None


def restore_projection_status(settings: RestoreSettings) -> dict[str, Any]:
    """Read persisted provenance without source, custody, writer or archive-key access."""
    try:
        with open_restore_target(settings) as (connection, metadata):
            row = (
                connection.execute(
                    text("""
                    SELECT p.baseline_hash,p.baseline_head_sequence,p.head_sequence,p.head_hash,
                        p.checkpoint_revision,p.projection_root,p.projected_records,
                        p.deferred_transitions,p.pending_at_baseline,p.unresolved_count,
                        r.head_sequence AS latest_head_sequence,r.head_hash AS latest_head_hash
                    FROM quarantine.projection_state p JOIN quarantine.recovery_state r
                    USING(restore_id) WHERE p.restore_id=:restore
                """),
                    {"restore": UUID(metadata.restore_id)},
                )
                .mappings()
                .one()
            )
            return _report(metadata.restore_id, _Projection.model_validate(dict(row)))
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_projection_unavailable") from None


def inspect_restore_projection(
    settings: RestoreSettings, family: str, *, limit: int = 25, cursor: str | None = None
) -> dict[str, Any]:
    """Inspect one bounded page bound to a projection root using SELECT-only credentials."""
    if family not in SUPPORTED_FAMILIES or type(limit) is not int or not 1 <= limit <= 64:
        raise ServiceFault("invalid_restore_inspection", 400)
    after, expected_root = 0, None
    if cursor is not None:
        if not isinstance(cursor, str) or re.fullmatch(r"[0-9a-f]{64}\.[0-9]{1,6}", cursor) is None:
            raise ServiceFault("invalid_restore_cursor", 400)
        expected_root, position = cursor.split(".")
        after = int(position)
        if after > MAX_PROJECTION_ROWS:
            raise ServiceFault("invalid_restore_cursor", 400)
    try:
        with open_restore_target(settings) as (connection, metadata):
            # One SQL snapshot joins state and page. Separate SELECTs under the
            # default READ COMMITTED isolation could mix concurrent projections.
            rows = (
                connection.execute(
                    text("""
                SELECT p.projection_root,page.ordinal,page.record
                FROM quarantine.projection_state p LEFT JOIN LATERAL (
                    SELECT ordinal,record FROM quarantine.projection_records
                    WHERE restore_id=p.restore_id AND family=:family AND ordinal>:after
                    ORDER BY ordinal LIMIT :limit
                ) page ON true WHERE p.restore_id=:restore
            """),
                    {
                        "restore": UUID(metadata.restore_id),
                        "family": family,
                        "after": after,
                        "limit": limit + 1,
                    },
                )
                .mappings()
                .all()
            )
            if not rows:
                raise ServiceFault("restore_projection_unavailable")
            root = rows[0]["projection_root"]
            if not isinstance(root, str) or re.fullmatch(_DIGEST, root) is None:
                raise ServiceFault("restore_projection_unavailable")
            if expected_root is not None and expected_root != root:
                raise ServiceFault("restore_projection_changed", 409)
            records = [row for row in rows if row["ordinal"] is not None]
            result: dict[str, Any] = {
                "projectionRoot": root,
                "items": [
                    validate_control_record(family, row["record"]) for row in records[:limit]
                ],
            }
            if len(records) > limit:
                result["nextCursor"] = root + "." + str(records[limit - 1]["ordinal"])
            if len(rfc8785.dumps(result)) > 1048576:
                raise ServiceFault("restore_inspection_limit")
            return result
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_projection_unavailable") from None
