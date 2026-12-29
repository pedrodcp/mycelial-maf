"""Ordinary quota reservations wait until every other check has passed."""

from __future__ import annotations

from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection

from mycelial.services.recovery_accounting_change_types import (
    AccountingChangePlan,
    AccountingOperation,
    QuotaAccountingState,
)
from mycelial.services.recovery_accounting_changes import (
    RELAY_BYTES,
    AccountingCapture,
    PreparedAccounting,
)
from mycelial.services.recovery_quota_accounting import (
    QUOTA_CAPTURE,
    QuotaCaptureTransaction,
    bind_quota_owner,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, charge_publisher


@dataclass
class _Database:
    """Keep the quota rows of one SQL transaction and log each quota update."""

    log: list[str]
    info: dict[str, Any] = field(default_factory=dict)
    storage: int = 0
    publishers: dict[UUID, int] = field(default_factory=dict)
    nested: bool = False

    def in_nested_transaction(self) -> bool:
        return self.nested

    def execute(self, statement: Any, values: dict[str, Any] | None = None) -> Any:
        sql = " ".join(str(statement).split())
        values = values or {}
        row: dict[str, int] | None = None
        scalar: Any = 0
        if sql.startswith("UPDATE control.storage_usage"):
            accepted = 0 <= self.storage + values["control"] <= values["control_limit"]
            self.storage += values["control"] if accepted else 0
            scalar = True if accepted else None
            self.log.append("storage updated")
        elif sql.startswith("UPDATE control.publication_usage"):
            self.publishers[values["principal"]] += values["control"]
            scalar = True
            self.log.append("publisher updated")
        elif sql.startswith("INSERT INTO control.publication_usage"):
            self.publishers.setdefault(values["principal"], 0)
        elif "FROM control.publication_usage" in sql:
            held = self.publishers.get(values["principal"])
            row = None if held is None else {"control_bytes": held, "payload_bytes": 0}
        elif "AS control_bytes,payload_bytes" in sql:
            row = {"control_bytes": self.storage, "payload_bytes": 0}
        return SimpleNamespace(
            mappings=lambda: SimpleNamespace(one=lambda: row, one_or_none=lambda: row),
            scalar_one=lambda: scalar,
            scalar_one_or_none=lambda: scalar,
        )


@dataclass
class _Custody:
    """Log each reservation, and refuse all of them during an outage."""

    log: list[str]
    outage: bool = False
    closed: bool = False
    saved: list[QuotaAccountingState] = field(default_factory=list)
    store: Any = field(
        default_factory=lambda: SimpleNamespace(settings=SimpleNamespace(instance_id=str(uuid4())))
    )

    def active(self, connection: Any) -> bool:
        return True

    def prepare(
        self,
        connection: Any,
        operation: AccountingOperation,
        subject: UUID,
        key: UUID,
        before: QuotaAccountingState,
        *,
        mandatory: bool,
        defer: bool,
        owner_operation: UUID,
        **_: Any,
    ) -> PreparedAccounting:
        plan = AccountingChangePlan(
            operation=operation,
            changeId=str(key),
            subjectId=str(subject),
            requestSha256=None,
            ownerOperationId=str(owner_operation),
            before=before,
        )
        waiting = PreparedAccounting(plan, None, None, mandatory, cast(Any, "intent"))
        if defer:
            return waiting
        try:
            return self.reserve(connection, waiting, 0.0)
        except ServiceFault:
            if not mandatory:
                raise
            return PreparedAccounting(plan, None, None, True)

    def reserve(
        self, connection: Any, prepared: PreparedAccounting, _: float
    ) -> PreparedAccounting:
        self.log.append(f"{prepared.plan.operation} reserved")
        if self.outage:
            raise ServiceFault("journal_unavailable")
        return PreparedAccounting(
            prepared.plan, None, cast(Any, "receipt"), prepared.mandatory, None
        )

    def confirm(self, prepared: PreparedAccounting, _: float) -> PreparedAccounting:
        self.log.append(f"{prepared.plan.operation} confirmed")
        if self.closed:
            raise ServiceFault("journal_capture_pending")
        return prepared

    def save(
        self, connection: Any, prepared: Any, after: QuotaAccountingState, *, prepaid: bool
    ) -> None:
        assert prepaid
        self.saved.append(after)


def _transaction(*, outage: bool = False) -> tuple[Any, _Custody, QuotaCaptureTransaction]:
    log: list[str] = []
    custody = _Custody(log, outage)
    database = _Database(log)
    quota = QuotaCaptureTransaction(cast(AccountingCapture, custody))
    database.info[QUOTA_CAPTURE] = quota
    bind_quota_owner(cast(Connection, database), uuid4())
    return database, custody, quota


def test_an_ordinary_change_is_reserved_after_its_last_quota_update() -> None:
    """A refusal before the commit must leave no reservation in custody."""
    database, custody, quota = _transaction()
    publisher = uuid4()
    charge(database, 100, 0, admission=False)
    charge_publisher(database, publisher, 40, 0)
    charge(database, 7, 0, admission=False)
    assert not [step for step in custody.log if "reserved" in step]

    keys, gap = quota.save(database)

    assert len(keys) == 2 and not gap
    assert custody.log[-2:] == ["storage_adjustment reserved", "publisher_adjustment reserved"]
    assert [state.controlCharged for state in custody.saved] == [107 + 2 * RELAY_BYTES, 40]


def test_an_outage_refuses_the_ordinary_transaction_before_its_relays() -> None:
    """The caller rolls back, because nothing can commit without a reservation."""
    database, custody, quota = _transaction(outage=True)
    charge(database, 100, 0, admission=False)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        quota.save(database)
    assert custody.saved == []


@pytest.mark.parametrize("earlier", [False, True])
def test_a_savepoint_charge_is_reserved_at_once(earlier: bool) -> None:
    """Its owner records a gap and continues, so it must learn of an outage there."""
    database, custody, _ = _transaction(outage=True)
    if earlier:
        charge(database, 100, 0, admission=False)
        assert custody.log == ["storage updated"]
    database.nested = True
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        charge(database, 100, 0, admission=False)
    assert custody.log[-1] == "storage_adjustment reserved"


def test_a_mandatory_change_still_commits_with_a_gap_during_an_outage() -> None:
    """A stop is reserved at once, and ordinary work after it is refused."""
    database, custody, quota = _transaction(outage=True)
    charge(database, 100, 0, safety=True, admission=False)
    assert custody.log == ["storage_adjustment reserved", "storage updated"]
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        charge(database, 1, 0, admission=False)
    assert quota.save(database) == ([], True)


@pytest.mark.parametrize("closed", [False, True])
def test_a_savepoint_reservation_is_confirmed_before_its_relay(closed: bool) -> None:
    """A rolled back savepoint releases the lock, so another change could close it."""
    database, custody, quota = _transaction()
    database.nested = True
    charge(database, 100, 0, admission=False)
    database.nested = False
    custody.closed = closed
    if closed:
        with pytest.raises(ServiceFault, match="journal_capture_pending"):
            quota.save(database)
        assert custody.saved == []
    else:
        assert len(quota.save(database)[0]) == 1
    assert custody.log[-1] == "storage_adjustment confirmed"
