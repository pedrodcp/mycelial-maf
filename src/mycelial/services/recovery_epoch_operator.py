"""Move a fenced source to the next capture epoch during a planned stop.

The cluster operator stops the agent and captures a fenced baseline first. These
steps then settle the open intents, propose the registry revision that starts the
rollover, and change the profile pins of the source. The custodian alone signs the
epoch. Each step keeps the source fenced when it fails, and can run again.

The baseline replaces the missing proof of some capture gaps. The seal names that
exact set, and only then does the source remove it. Nothing here reads a payload,
publishes a relay or proves that a worker or an external effect stopped.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import create_pool
from mycelial.services.recovery_baseline import (
    FencedBaseline,
    database_fingerprint,
    require_unchanged_source,
)
from mycelial.services.recovery_coverage import covered_scopes
from mycelial.services.recovery_first_bound import receipt_trust
from mycelial.services.recovery_gap_closure import closable_gaps, close_gaps
from mycelial.services.recovery_journal import (
    MAX_ABORTED_INTENTS,
    AccountingChangeIntent,
    ActionChangeIntent,
    AllocationClaimCloseIntent,
    AllocationClaimIntent,
    AllocationObservationIntent,
    AllocationPlanIntent,
    AllocationTaskIntent,
    BaselineRegistration,
    ChildChangeIntent,
    ClientProfile,
    ClosedGaps,
    DeliveryChangeIntent,
    EpochCoverage,
    EpochOpenData,
    EpochSealData,
    IntentRequest,
    JournalCheckpoint,
    OperatorRegistry,
    Scope,
    SessionChangeIntent,
    SignedRecord,
    TaskAcceptanceIntent,
    WorkerLaunchIntent,
    canonical,
)
from mycelial.services.restore_journal import VerifiedRestoreEvidence
from mycelial.services.settings import DatabaseSettings, ServiceFault

# The owner of each of these writes its relay in the commit that changes the row.
# Other intents, such as a file or a checkpoint removal, can act before their relay.
_RELAYED_INTENTS = (
    AccountingChangeIntent,
    ActionChangeIntent,
    AllocationClaimCloseIntent,
    AllocationClaimIntent,
    AllocationObservationIntent,
    AllocationPlanIntent,
    AllocationTaskIntent,
    ChildChangeIntent,
    DeliveryChangeIntent,
    SessionChangeIntent,
    TaskAcceptanceIntent,
    WorkerLaunchIntent,
)


@dataclass(frozen=True)
class Settlement:
    """Separate the intents that never committed from the ones that stay unknown."""

    aborted: tuple[str, ...]
    carried: tuple[str, ...]
    closed_gaps: ClosedGaps | None = None
    covered: tuple[Scope, ...] = ()
    # Custody accepts the proposal only while this is its newest checkpoint.
    checkpoint_revision: int | None = None


@dataclass(frozen=True)
class ProfileChange:
    """Name one enrolled producer profile and its successor for the new epoch."""

    before: ClientProfile
    after: ClientProfile


def linked_profile(
    profile: ClientProfile, baseline: FencedBaseline, registry_revision: int
) -> ClientProfile:
    """Return the profile of the same producer for the epoch after this baseline.

    The profile can be older than the epoch of the baseline when an earlier rollover
    did not reach the source. The baseline still holds everything the source did.
    """
    manifest = baseline.manifest
    if (
        (profile.authorityRef, profile.streamId) != (manifest.authorityRef, manifest.streamId)
        or profile.epoch > manifest.epoch
        or registry_revision <= profile.registryRevision
    ):
        raise ServiceFault("epoch_profile_mismatch", 409)
    return ClientProfile.model_validate(
        profile.model_dump()
        | {
            "epoch": manifest.epoch + 1,
            "firstEpoch": profile.identity_epoch,
            "registryRevision": registry_revision,
            "minimumHeadSequence": manifest.headSequence,
            "minimumHeadHash": manifest.headHash,
            "minimumCheckpointRevision": manifest.checkpointRevision,
        }
    )


def propose_rollover(
    registry: OperatorRegistry, baseline: FencedBaseline, settlement: Settlement
) -> OperatorRegistry:
    """Return the next registry revision; only the custodian operator can install it."""
    manifest = baseline.manifest
    authorities = []
    for registration in registry.authorities:
        if registration.authorityRef == manifest.authorityRef:
            if (registration.streamId, registration.activeEpoch) != (
                manifest.streamId,
                manifest.epoch,
            ):
                raise ServiceFault("epoch_registry_mismatch", 409)
            changes = {
                "activeEpoch": registration.activeEpoch + 1,
                "firstEpoch": registration.firstEpoch or registration.activeEpoch,
                "baseline": BaselineRegistration(
                    fileSha256=baseline.file_sha256,
                    fileBytes=baseline.path.stat().st_size,
                    manifest=manifest,
                ),
                "closingCheckpointRevision": settlement.checkpoint_revision,
                "abortedIntents": list(settlement.aborted),
                "closedGaps": settlement.closed_gaps,
                "coverage": EpochCoverage(
                    scopes=list(settlement.covered), stateRoot=manifest.stateRoot
                )
                if settlement.covered
                else None,
            }
            registration = registration.model_copy(update=changes)
        authorities.append(registration)
    if authorities == registry.authorities:
        raise ServiceFault("epoch_registry_mismatch", 409)
    revised = registry.model_copy(
        update={"registryRevision": registry.registryRevision + 1, "authorities": authorities}
    )
    return OperatorRegistry.model_validate(revised.model_dump())


def _database(admin: Connection, name: str, baseline: FencedBaseline) -> tuple[int, bool, int, str]:
    """Find the exact database that the baseline fenced and its connection rules."""
    oid, allowed, fingerprint = database_fingerprint(admin, name, baseline.manifest.authorityRef)
    if fingerprint != baseline.manifest.fence.databaseSha256:
        raise ServiceFault("epoch_source_mismatch", 409)
    limit, superuser = admin.execute(
        text(
            "SELECT datconnlimit,(SELECT rolsuper FROM pg_roles WHERE rolname=current_user) "
            "FROM pg_database WHERE oid=:oid"
        ),
        {"oid": oid},
    ).one()
    if superuser is not True:
        # Only a superuser passes the zero connection limit below.
        raise ServiceFault("epoch_operator_required", 403)
    return oid, allowed, limit, admin.dialect.identifier_preparer.quote(name)


def _alone(admin: Connection, oid: int) -> None:
    # The workers of the server itself, such as autovacuum, change no row of the state.
    others = admin.execute(
        text(
            "SELECT count(*) FROM pg_stat_activity WHERE datid=:oid "
            "AND backend_type NOT LIKE 'autovacuum%' AND backend_type<>'parallel worker'"
        ),
        {"oid": oid},
    ).scalar_one()
    if others > 1:
        raise ServiceFault("epoch_source_not_fenced", 409)


@contextmanager
def _fenced_source(
    operator: DatabaseSettings, name: str, baseline: FencedBaseline, *, release: int | None = None
) -> Iterator[Connection]:
    """Open one operator transaction while every other role stays disconnected.

    A connection limit of zero refuses each role that is not a superuser. The runtime
    refuses to start as a superuser. The database accepts connections again only
    after a commit with ``release``, which is the connection limit to set.
    """
    admin_pool = create_pool(operator, 1, control=False)
    source_pool = create_pool(operator.model_copy(update={"name": name}), 1, control=False)
    try:
        with admin_pool.connect().execution_options(isolation_level="AUTOCOMMIT") as admin:
            oid, allowed, limit, quoted = _database(admin, name, baseline)
            if allowed and limit != 0:
                raise ServiceFault("epoch_source_not_fenced", 409)
            released = False
            admin.execute(text(f"ALTER DATABASE {quoted} CONNECTION LIMIT 0"))
            admin.execute(text(f"ALTER DATABASE {quoted} ALLOW_CONNECTIONS true"))
            try:
                with source_pool.begin() as connection:
                    _alone(admin, oid)
                    connection.execute(text("SET LOCAL statement_timeout='120s'"))
                    yield connection
                    _alone(admin, oid)
                if release is not None:
                    source_pool.dispose()
                    admin.execute(text(f"ALTER DATABASE {quoted} CONNECTION LIMIT {int(release)}"))
                    released = True
            finally:
                if not released:
                    admin.execute(text(f"ALTER DATABASE {quoted} ALLOW_CONNECTIONS false"))
    except SQLAlchemyError:
        raise ServiceFault("epoch_source_unavailable") from None
    finally:
        source_pool.dispose()
        admin_pool.dispose()


def _columns(connection: Connection) -> dict[str, dict[str, str]]:
    """Read the control catalogue once; no journal or archive field names a table."""
    tables: dict[str, dict[str, str]] = {}
    for table, column, kind in connection.execute(
        text(
            "SELECT c.relname::text,a.attname::text,a.atttypid::regtype::text FROM pg_class c "
            "JOIN pg_attribute a ON a.attrelid=c.oid "
            "WHERE c.relnamespace='control'::regnamespace AND c.relkind IN ('r','p') "
            "AND a.attnum>0 AND NOT a.attisdropped ORDER BY 1,a.attnum"
        )
    ):
        tables.setdefault(table, {})[column] = kind
    return tables


def _any(connection: Connection, statement: str) -> bool:
    return bool(connection.execute(text(f"SELECT EXISTS({statement})")).scalar_one())


def _require_published(connection: Connection, tables: dict[str, dict[str, str]]) -> None:
    """Refuse while a committed relay has no terminal; the agent must publish it first."""
    for table, columns in tables.items():
        if {"intent_receipt", "terminal_receipt"} <= set(columns) and _any(
            connection,
            f'SELECT 1 FROM control."{table}" '  # noqa: S608 -- the name is from the catalogue.
            "WHERE intent_receipt IS NOT NULL AND terminal_receipt IS NULL",
        ):
            raise ServiceFault("epoch_relay_pending", 409)


def _has_gap(connection: Connection, tables: dict[str, dict[str, str]]) -> bool:
    """Report any sign that a change committed without its relay."""
    for table, columns in tables.items():
        if table.endswith("_gaps"):
            found = _any(connection, f'SELECT 1 FROM control."{table}"')  # noqa: S608
        else:
            flags = [name for name, kind in columns.items() if "gap" in name and kind == "boolean"]
            found = bool(flags) and _any(
                connection,
                f'SELECT 1 FROM control."{table}" WHERE '  # noqa: S608
                + " OR ".join(f'"{name}"' for name in flags),
            )
        if found:
            return True
    return False


def _open_intents(evidence: VerifiedRestoreEvidence) -> list[SignedRecord]:
    """List the intents of the present epoch that have no terminal, oldest first."""
    terminals = {
        signed.record.transactionId
        for signed in evidence.records
        if signed.record.phase == "commit"
    }
    return [
        signed
        for signed in evidence.records
        if signed.record.phase == "intent"
        and signed.record.transactionId not in terminals
        and signed.record.epoch == evidence.checkpoint.epoch
    ]


def _relayed(signed: SignedRecord) -> bool:
    data = signed.record.data
    return isinstance(data, _RELAYED_INTENTS) or (
        # A coordinator fence writes its generation and its relay in one commit.
        isinstance(data, IntentRequest)
        and data.scopes == ["fencing"]
        and [entity.family for entity in data.entities] == ["coordinator"]
    )


def _covered_after_closure(connection: Connection, gaps: ClosedGaps | None) -> tuple[Scope, ...]:
    """Close the gaps as the activation will, read the coverage and undo every change."""
    trial = connection.begin_nested()
    try:
        connection.execute(text("SET LOCAL session_replication_role='replica'"))
        close_gaps(connection, gaps)
        return tuple(covered_scopes(connection))
    finally:
        trial.rollback()


def settle_open_intents(
    operator: DatabaseSettings,
    database: str,
    baseline: FencedBaseline,
    evidence: VerifiedRestoreEvidence,
) -> Settlement:
    """Find the intents whose source transaction definitely rolled back.

    The fence proves that no old transaction can still commit. An intent is aborted
    only when its family writes a relay in the same commit, the source has no trace
    of it, and the source has no open gap at all. Everything else stays carried.
    """
    checkpoint, manifest = evidence.checkpoint, baseline.manifest
    if (checkpoint.authorityRef, checkpoint.streamId, checkpoint.epoch) != (
        manifest.authorityRef,
        manifest.streamId,
        manifest.epoch,
    ) or (checkpoint.headSequence, checkpoint.headHash) != (
        manifest.headSequence,
        manifest.headHash,
    ):
        raise ServiceFault("epoch_journal_mismatch", 409)
    unresolved = _open_intents(evidence)
    candidates = {
        signed.recordHash: str(signed.record.transactionId)
        for signed in [value for value in unresolved if _relayed(value)][:MAX_ABORTED_INTENTS]
    }
    with _fenced_source(operator, database, baseline) as connection:
        tables = _columns(connection)
        _require_published(connection, tables)
        require_unchanged_source(connection, baseline)
        gaps = closable_gaps(connection)
        covered = _covered_after_closure(connection, gaps)
        if candidates and _has_gap(connection, tables):
            candidates = {}
        for table in tables:
            if not candidates:
                break
            traces = connection.execute(
                text(
                    # Convert each row once, not once for each candidate.
                    f"WITH t AS MATERIALIZED (SELECT to_jsonb(r)::text AS body "  # noqa: S608
                    f'FROM control."{table}" r) SELECT DISTINCT c.hash FROM t '
                    "JOIN unnest(CAST(:hashes AS text[]),CAST(:transactions AS text[])) "
                    "AS c(hash,transaction) ON strpos(t.body,c.hash)>0 "
                    "OR strpos(t.body,c.transaction)>0"
                ),
                {"hashes": list(candidates), "transactions": list(candidates.values())},
            ).scalars()
            for trace in traces:
                del candidates[trace]
    return Settlement(
        tuple(sorted(candidates)),
        tuple(signed.recordHash for signed in unresolved if signed.recordHash not in candidates),
        gaps,
        covered,
        checkpoint.checkpointRevision,
    )


def _require_opening(baseline: FencedBaseline, evidence: VerifiedRestoreEvidence) -> None:
    """Join the pins to the signed seal and opening that name this exact baseline."""
    manifest, checkpoint = baseline.manifest, evidence.checkpoint
    boundary = evidence.records[manifest.headSequence : manifest.headSequence + 2]
    if len(boundary) != 2:
        raise ServiceFault("epoch_not_open", 409)
    seal, opening = (signed.record.data for signed in boundary)
    if (
        checkpoint.epoch != manifest.epoch + 1
        or checkpoint.baselineHash != baseline.file_sha256
        or (checkpoint.authorityRef, checkpoint.streamId)
        != (manifest.authorityRef, manifest.streamId)
        or not isinstance(seal, EpochSealData)
        or not isinstance(opening, EpochOpenData)
        or opening.link != seal.link
        or seal.link.baselineHash != baseline.file_sha256
    ):
        raise ServiceFault("epoch_not_open", 409)


def _pin(profile: ClientProfile) -> str:
    return hashlib.sha256(canonical(profile)).hexdigest()


def _change_pins(
    connection: Connection,
    tables: dict[str, dict[str, str]],
    changes: Sequence[ProfileChange],
) -> dict[str, int]:
    """Replace each old pin, then prove that no enrollment names another profile."""
    # The pins are immutable for every runtime and migration role. This transaction
    # changes only the profile digest and the epoch that belong to it.
    connection.execute(text("SET LOCAL session_replication_role='replica'"))
    changed: dict[str, int] = {}
    for table, columns in tables.items():
        if not table.startswith("recovery_") or "profile_sha256" not in columns:
            continue
        for change in changes:
            values: dict[str, Any] = {"before": _pin(change.before), "after": _pin(change.after)}
            assignments = ["profile_sha256=:after"]
            if table.endswith("_enrollment") and "epoch" in columns:
                assignments.append("epoch=:epoch")
                values["epoch"] = change.after.epoch
            if "trust_sha256" in columns:
                assignments.append("trust_sha256=:trust")
                values["trust"] = receipt_trust(change.after)
            count = connection.execute(
                text(
                    f'UPDATE control."{table}" SET {",".join(assignments)} '  # noqa: S608
                    "WHERE profile_sha256=:before"
                ),
                values,
            ).rowcount
            changed[table] = changed.get(table, 0) + count
        if _any(
            connection,
            f'SELECT 1 FROM control."{table}" WHERE profile_sha256 IS NOT NULL '  # noqa: S608
            "AND profile_sha256<>ALL('{" + ",".join(_pin(value.after) for value in changes) + "}')",
        ):
            raise ServiceFault("epoch_profile_missing", 409)
    return changed


def _activated(
    connection: Connection,
    tables: dict[str, dict[str, str]],
    changes: Sequence[ProfileChange],
) -> bool:
    """Find a commit of this same step whose release of the fence did not finish."""
    known = "'{" + ",".join(_pin(value.after) for value in changes) + "}'"
    pinned = [
        table
        for table, columns in tables.items()
        if table.startswith("recovery_") and "profile_sha256" in columns
    ]
    return any(
        _any(connection, f'SELECT 1 FROM control."{table}" WHERE profile_sha256=ANY({known})')  # noqa: S608
        for table in pinned
    ) and not any(
        _any(connection, f'SELECT 1 FROM control."{table}" WHERE profile_sha256<>ALL({known})')  # noqa: S608
        for table in pinned
    )


def activate_source(
    operator: DatabaseSettings,
    database: str,
    baseline: FencedBaseline,
    evidence: VerifiedRestoreEvidence,
    profiles: Sequence[ClientProfile],
    *,
    connection_limit: int = -1,
) -> tuple[ProfileChange, ...]:
    """Change every profile pin and close the signed gaps in one transaction.

    The source can start after that commit. A refusal changes nothing.

    ``profiles`` are the enrolled profiles of the closed epoch. ``evidence`` comes
    from a fresh checkpoint of the new epoch. The operator writes each returned
    profile to its protected file before the agent starts.
    """
    if not profiles or not -1 <= connection_limit <= 262143 or connection_limit == 0:
        raise ServiceFault("epoch_profile_mismatch", 400)
    _require_opening(baseline, evidence)
    seal = evidence.records[baseline.manifest.headSequence].record.data
    assert isinstance(seal, EpochSealData)  # noqa: S101 -- checked by the join above.
    changes = tuple(
        ProfileChange(value, linked_profile(value, baseline, seal.registryRevision))
        for value in profiles
    )
    with _fenced_source(operator, database, baseline, release=connection_limit) as connection:
        tables = _columns(connection)
        _require_published(connection, tables)
        if not _activated(connection, tables, changes):
            require_unchanged_source(connection, baseline)
            _change_pins(connection, tables, changes)
            close_gaps(connection, seal.link.closedGaps)
            coverage = seal.link.coverage
            if coverage is not None and not (
                set(coverage.scopes) <= set(covered_scopes(connection))
            ):
                raise ServiceFault("epoch_coverage_mismatch", 409)
    return changes


def release_source_fence(
    operator: DatabaseSettings,
    database: str,
    baseline: FencedBaseline,
    checkpoint: JournalCheckpoint,
    *,
    recapture: bool = False,
    connection_limit: int = -1,
) -> None:
    """Let the source start again without a rollover, for example to publish relays.

    ``checkpoint`` is fresh and comes from custody. After custody opened a later epoch,
    the profiles of the source are closed, so an agent that starts only makes new gaps.
    Then the fence opens only for the next baseline (``recapture``), with a stopped agent.

    That checkpoint also ends each earlier proposal, because custody accepts a proposal
    only while its own checkpoint is the newest one.
    """
    if not -1 <= connection_limit <= 262143 or connection_limit == 0:
        raise ServiceFault("epoch_profile_mismatch", 400)
    manifest = baseline.manifest
    if (checkpoint.authorityRef, checkpoint.streamId) != (
        manifest.authorityRef,
        manifest.streamId,
    ) or checkpoint.epoch < manifest.epoch:
        raise ServiceFault("epoch_journal_mismatch", 409)
    if checkpoint.epoch > manifest.epoch and not recapture:
        raise ServiceFault("epoch_already_open", 409)
    with _fenced_source(operator, database, baseline, release=connection_limit) as connection:
        # A baseline that was captured again names the new epoch, but the source still has
        # the closed profiles.
        if not recapture and any(
            _any(
                connection,
                f'SELECT 1 FROM control."{table}" WHERE epoch<{int(checkpoint.epoch)}',  # noqa: S608
            )
            for table, columns in _columns(connection).items()
            if table.startswith("recovery_")
            and table.endswith("_enrollment")
            and "epoch" in columns
        ):
            raise ServiceFault("epoch_already_open", 409)
