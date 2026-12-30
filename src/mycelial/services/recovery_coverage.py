"""Find the recovery scopes that a source covers, and report the ones that it loses.

A scope is covered when its producers are enrolled and no open gap can hold a change
of that scope. The operator checks this in the fenced source of a planned stop. The
running agent only takes a claim away: it reports each new gap to custody, which then
stops the claim until the next epoch.

A gap just before the loss of the source cannot be reported. Coverage therefore means
"covered up to this signed head", and a restore still checks the live state.
"""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import Connection, text

from mycelial.services.database import require_schema
from mycelial.services.recovery_journal import (
    ClientProfile,
    JournalClient,
    Scope,
    protected_json,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore

COVERAGE_POLL_SECONDS = 10.0

# The capture matrices of tickets 41 to 48 describe these exact schemas. Add a new
# schema only after a check that each of its new changes has a record or a gap.
QUALIFIED_SCHEMAS = frozenset({"0107_administrator_recovery"})

_ENROLLMENTS: dict[Scope, tuple[str, ...]] = {
    "accounting": (
        "recovery_accounting_enrollment",
        "recovery_accounting_changes_enrollment",
        "recovery_child_changes_enrollment",
        "recovery_delivery_enrollment",
        "recovery_work_enrollment",
    ),
    "action": (
        "recovery_action_enrollment",
        "recovery_action_change_enrollment",
        "recovery_child_changes_enrollment",
    ),
    "child": ("recovery_child_changes_enrollment", "recovery_work_enrollment"),
    # The first record of any kind enrolls the producer. Every other kind of record or
    # removal then needs its own record or leaves a gap. The operator enrolls the floor.
    "deletion": ("recovery_retention_enrollment", "recovery_retention_floor_enrollment"),
    "delivery": ("recovery_delivery_enrollment",),
    "fencing": ("recovery_capture_enrollment",),
    "revocation": ("recovery_authority_enrollment", "recovery_revocation_enrollment"),
    "session": ("recovery_child_changes_enrollment", "recovery_work_enrollment"),
}


@dataclass(frozen=True)
class _GapSource:
    """Name one gap store and every scope that its records can carry."""

    rows: str
    scopes: tuple[Scope, ...]


_GAPS = (
    _GapSource("recovery_accounting_gaps", ("accounting",)),
    _GapSource("retention_health WHERE quota_metadata_gap", ("accounting",)),
    _GapSource("recovery_action_change_gaps", ("action",)),
    _GapSource("recovery_action_change_health WHERE gap_overflow", ("action",)),
    # One stop or launch record can carry the usage, the child and its session.
    _GapSource("recovery_child_gaps", ("accounting", "action", "child", "session")),
    _GapSource("recovery_session_gaps", ("accounting", "child", "session")),
    _GapSource("recovery_delivery_gaps", ("accounting", "delivery")),
    _GapSource("membership_observations WHERE recovery_gap", ("revocation",)),
    _GapSource("activation_slots WHERE recovery_gap", ("revocation",)),
)
# A hold is a denial that waits for its record. It ends as a record or as a gap within
# seconds, so it only stops a new claim.
_HOLD = _GapSource("membership_observations WHERE recovery_hold", ("revocation",))


def _found(connection: Connection, sources: Collection[_GapSource]) -> set[Scope]:
    lost: set[Scope] = set()
    # The runtime role cannot read every store of deletion gaps, so SQL answers for them.
    if connection.execute(text("SELECT control.deletion_capture_gap()")).scalar_one():
        lost.add("deletion")
    for source in sources:
        if connection.execute(
            text(f"SELECT EXISTS(SELECT FROM control.{source.rows})")  # noqa: S608 -- fixed.
        ).scalar_one():
            lost.update(source.scopes)
    return lost


def _qualified(connection: Connection) -> bool:
    revision = connection.execute(
        text("SELECT version_num FROM control.alembic_version")
    ).scalar_one()
    return revision in QUALIFIED_SCHEMAS


def lost_scopes(connection: Connection) -> set[Scope]:
    """Return each scope in which a committed change has no record."""
    if not _qualified(connection):
        return set(_ENROLLMENTS)
    return _found(connection, _GAPS)


def covered_scopes(connection: Connection) -> list[Scope]:
    """Return the scopes with every producer enrolled and no gap; the caller holds a fence."""
    if not _qualified(connection):
        return []
    open_scopes = _found(connection, (*_GAPS, _HOLD))
    return sorted(
        scope
        for scope, tables in _ENROLLMENTS.items()
        if scope not in open_scopes
        and all(
            connection.execute(
                text(f"SELECT EXISTS(SELECT FROM control.{table})")  # noqa: S608 -- fixed.
            ).scalar_one()
            for table in tables
        )
    )


class CoverageReporter:
    """Tell custody about new gaps from the running agent, never about new coverage."""

    def __init__(self, store: ControlStore) -> None:
        """Use the first configured producer profile; each producer may report every scope."""
        settings = store.settings
        paths = (
            settings.recovery_journal_profile,
            settings.recovery_accounting_journal_profile,
            settings.recovery_action_journal_profile,
            settings.recovery_authority_journal_profile,
        )
        self.store = store
        self.path = next((Path(path) for path in paths if path is not None), None)
        self._reported: set[Scope] = set()

    def report_due(self) -> None:
        """Repeat the exact report until custody confirms it; the gap itself stays local."""
        if self.path is None:
            return
        with self.store.pools.control.begin() as connection:
            require_schema(connection, runtime=True)
            lost = lost_scopes(connection)
        if lost <= self._reported:
            return
        profile = ClientProfile.model_validate(protected_json(self.path, 65536))
        # The first epoch has no baseline link, so it can hold no claim to end.
        if profile.firstEpoch is not None:
            with JournalClient(self.path) as client:
                if client.report_coverage_lost(lost).epoch != profile.epoch:
                    raise ServiceFault("journal_epoch_mismatch", 409)
        self._reported |= lost
