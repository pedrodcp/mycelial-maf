"""Check the relay reclaim rules that need neither PostgreSQL nor a custodian (ticket 62)."""

from __future__ import annotations

import itertools
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.services import recovery_relay_reclaim as reclaim
from mycelial.services import store as store_module
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    RelayReclaimer,
)
from mycelial.services.settings import ServiceFault

INSTANCE = UUID(int=402)
RELAY = 32_768


@dataclass
class Rows:
    """Answer the ledger query with fixed rows."""

    rows: list[tuple[UUID, int, UUID | None]]

    def execute(self, *_: Any) -> Rows:
        """Return this result for every statement."""
        return self

    def all(self) -> list[tuple[UUID, int, UUID | None]]:
        """Return the fixed rows."""
        return self.rows


@dataclass
class Family:
    """Serve prepared pages in order."""

    kind: RelayKind
    pages: list[RelayPage]
    calls: list[int] = field(default_factory=list)

    def page(self, connection: Any, after: int, limit: int) -> RelayPage:
        """Return the next page and remember the requested position."""
        assert limit == reclaim.MAX_BATCH_RELAYS
        self.calls.append(after)
        return self.pages.pop(0) if self.pages else RelayPage(Path("/profile"), (), None)


def _candidate(ordinal: int, *, seals: bool = False) -> RelayCandidate:
    receipt = SimpleNamespace(recordHash=f"{ordinal:064x}")
    return RelayCandidate(uuid4(), ordinal, f"{ordinal:064x}", cast(Any, receipt), RELAY, seals)


def _reclaimer(
    *families: Family, ledger: list[Any] | None = None, accounting: bool = True
) -> RelayReclaimer:
    connection = Rows(ledger or [])
    store = SimpleNamespace(
        settings=SimpleNamespace(instance_id=str(INSTANCE)),
        pools=SimpleNamespace(ordinary=SimpleNamespace(begin=lambda: nullcontext(connection))),
        accounting=SimpleNamespace(active=lambda _: accounting),
    )
    return RelayReclaimer(cast(Any, store), cast(Any, families))


def test_reclaim_schemas_are_one_chain_and_export_no_reclaim_table() -> None:
    """The reclaim tables are known to the exporter and never exported."""
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from mycelial.services import (
        control_backup_v81,
        control_backup_v82,
        control_backup_v83,
        control_backup_v85,
        control_backup_v86,
        control_backup_v87,
        control_backup_v88,
        control_backup_v89,
        control_backup_v90,
        control_backup_v91,
        control_backup_v92,
        control_backup_v93,
        control_backup_v94,
        control_backup_v95,
        control_backup_v96,
        control_backup_v97,
        control_backup_v98,
        control_backup_v99,
        control_backup_v100,
        control_backup_v101,
        control_backup_v102,
        control_backup_v103,
        control_backup_v104,
        control_backup_v105,
        control_backup_v107,
        database,
    )
    from mycelial.services.control_exports import TABLE_SET_VERSION
    from mycelial.services.migrations.versions import (
        v0082_relay_reclaim,
        v0083_delivery_reclaim,
        v0085_accounting_reclaim,
        v0087_goal_reclaim,
        v0088_child_reclaim,
        v0089_action_reclaim,
        v0090_session_reclaim,
        v0091_worker_session_reclaim,
        v0092_authority_reclaim,
        v0093_membership_reclaim,
        v0094_allocation_reclaim,
        v0095_action_claim_reclaim,
        v0096_consent_reclaim,
        v0097_content_reclaim,
        v0098_finished_job_reclaim,
        v0099_acceptance_reclaim,
        v0100_closed_item_markers,
        v0101_session_markers,
        v0102_goal_markers,
        v0103_waiting_input_quarantine,
        v0104_deletion_coverage,
        v0105_restore_gate,
        v0106_restored_event_holds,
        v0107_administrator_recovery,
    )
    from mycelial.services.restore_records import SUPPORTED_CATALOGS

    config = Config()
    config.set_main_option("script_location", str(Path(database.__file__).with_name("migrations")))
    script = ScriptDirectory.from_config(config)
    assert script.get_heads() == [database.SCHEMA_REVISION]
    for name, parent in (
        ("0107_administrator_recovery", "0106_restored_event_holds"),
        ("0106_restored_event_holds", "0105_restore_gate"),
        ("0105_restore_gate", "0104_deletion_coverage"),
        ("0104_deletion_coverage", "0103_waiting_input_quarantine"),
        ("0103_waiting_input_quarantine", "0102_goal_markers"),
        ("0102_goal_markers", "0101_session_markers"),
        ("0101_session_markers", "0100_closed_item_markers"),
        ("0100_closed_item_markers", "0099_acceptance_reclaim"),
        ("0099_acceptance_reclaim", "0098_finished_job_reclaim"),
        ("0098_finished_job_reclaim", "0097_content_reclaim"),
        ("0097_content_reclaim", "0096_consent_reclaim"),
        ("0096_consent_reclaim", "0095_action_claim_reclaim"),
        ("0095_action_claim_reclaim", "0094_allocation_reclaim"),
        ("0094_allocation_reclaim", "0093_membership_reclaim"),
        ("0093_membership_reclaim", "0092_authority_reclaim"),
        ("0092_authority_reclaim", "0091_worker_session_reclaim"),
        ("0091_worker_session_reclaim", "0090_session_reclaim"),
        ("0090_session_reclaim", "0089_action_reclaim"),
        ("0089_action_reclaim", "0088_child_reclaim"),
        ("0088_child_reclaim", "0087_goal_reclaim"),
        ("0087_goal_reclaim", "0086_checkpoint_limits"),
        ("0085_accounting_reclaim", "0083_delivery_reclaim"),
        ("0083_delivery_reclaim", "0082_relay_reclaim"),
        ("0082_relay_reclaim", "0081_delivery_changes"),
    ):
        revision = script.get_revision(name)
        assert revision is not None and revision.down_revision == parent
    assert SUPPORTED_CATALOGS["0082_relay_reclaim"] == "control-v82"
    assert SUPPORTED_CATALOGS["0083_delivery_reclaim"] == "control-v83"
    assert SUPPORTED_CATALOGS["0085_accounting_reclaim"] == "control-v85"
    assert TABLE_SET_VERSION == SUPPORTED_CATALOGS[database.SCHEMA_REVISION]
    added = set(control_backup_v82.SOURCE_COLUMNS) - set(control_backup_v81.SOURCE_COLUMNS)
    assert added == {
        "recovery_relay_charges",
        "recovery_relay_reclaim_batch",
        "recovery_relay_reclaim_role",
        "recovery_relay_tombstones",
    }
    assert control_backup_v82.TABLES == control_backup_v81.TABLES
    assert control_backup_v83.TABLES == control_backup_v82.TABLES
    assert control_backup_v83.SOURCE_COLUMNS == control_backup_v82.SOURCE_COLUMNS
    assert control_backup_v85.TABLES == control_backup_v83.TABLES
    assert control_backup_v85.SOURCE_COLUMNS == control_backup_v83.SOURCE_COLUMNS
    assert control_backup_v87.TABLES == control_backup_v86.TABLES
    assert control_backup_v87.SOURCE_COLUMNS == control_backup_v86.SOURCE_COLUMNS
    assert control_backup_v88.TABLES == control_backup_v87.TABLES
    assert control_backup_v88.SOURCE_COLUMNS == control_backup_v87.SOURCE_COLUMNS
    assert control_backup_v89.TABLES == control_backup_v88.TABLES
    assert control_backup_v89.SOURCE_COLUMNS == control_backup_v88.SOURCE_COLUMNS
    assert control_backup_v90.TABLES == control_backup_v89.TABLES
    assert control_backup_v90.SOURCE_COLUMNS == control_backup_v89.SOURCE_COLUMNS
    assert control_backup_v91.TABLES == control_backup_v90.TABLES
    assert control_backup_v91.SOURCE_COLUMNS == control_backup_v90.SOURCE_COLUMNS
    assert control_backup_v92.TABLES == control_backup_v91.TABLES
    assert control_backup_v92.SOURCE_COLUMNS == control_backup_v91.SOURCE_COLUMNS
    assert control_backup_v93.TABLES == control_backup_v92.TABLES
    assert control_backup_v93.SOURCE_COLUMNS == control_backup_v92.SOURCE_COLUMNS
    assert control_backup_v94.TABLES == control_backup_v93.TABLES
    assert control_backup_v94.SOURCE_COLUMNS == control_backup_v93.SOURCE_COLUMNS
    assert control_backup_v95.TABLES == control_backup_v94.TABLES
    assert control_backup_v95.SOURCE_COLUMNS == control_backup_v94.SOURCE_COLUMNS
    assert control_backup_v96.TABLES == control_backup_v95.TABLES
    assert control_backup_v96.SOURCE_COLUMNS == control_backup_v95.SOURCE_COLUMNS
    assert control_backup_v97.TABLES == control_backup_v96.TABLES
    assert control_backup_v97.SOURCE_COLUMNS == control_backup_v96.SOURCE_COLUMNS
    assert control_backup_v98.TABLES == control_backup_v97.TABLES
    assert control_backup_v98.SOURCE_COLUMNS == control_backup_v97.SOURCE_COLUMNS
    assert control_backup_v99.TABLES == control_backup_v98.TABLES
    assert control_backup_v99.SOURCE_COLUMNS == control_backup_v98.SOURCE_COLUMNS
    assert control_backup_v100.TABLES == control_backup_v99.TABLES
    assert control_backup_v100.SOURCE_COLUMNS == control_backup_v99.SOURCE_COLUMNS
    assert control_backup_v101.TABLES == control_backup_v100.TABLES
    assert control_backup_v101.SOURCE_COLUMNS == control_backup_v100.SOURCE_COLUMNS
    assert control_backup_v102.TABLES == control_backup_v101.TABLES
    assert control_backup_v102.SOURCE_COLUMNS == control_backup_v101.SOURCE_COLUMNS
    assert control_backup_v103.TABLES == control_backup_v102.TABLES
    assert control_backup_v103.SOURCE_COLUMNS == control_backup_v102.SOURCE_COLUMNS
    assert control_backup_v104.TABLES == control_backup_v103.TABLES
    assert control_backup_v104.SOURCE_COLUMNS == control_backup_v103.SOURCE_COLUMNS
    assert control_backup_v105.TABLES[:-1] == control_backup_v104.TABLES
    assert control_backup_v105.TABLES[-1].name == "restored_holds"
    added = control_backup_v105.SOURCE_COLUMNS.keys() - control_backup_v104.SOURCE_COLUMNS.keys()
    assert added == {"restored_holds", "restore_state", "restore_enablements"}
    assert control_backup_v105.SOURCE_COLUMNS.items() >= control_backup_v104.SOURCE_COLUMNS.items()
    assert control_backup_v107.TABLES[:-1] == control_backup_v105.TABLES
    added = control_backup_v107.SOURCE_COLUMNS.keys() - control_backup_v105.SOURCE_COLUMNS.keys()
    assert added == {"administrator_changes"}
    assert control_backup_v107.SOURCE_COLUMNS.items() >= control_backup_v105.SOURCE_COLUMNS.items()
    for migration in (
        v0082_relay_reclaim,
        v0083_delivery_reclaim,
        v0085_accounting_reclaim,
        v0087_goal_reclaim,
        v0088_child_reclaim,
        v0089_action_reclaim,
        v0090_session_reclaim,
        v0091_worker_session_reclaim,
        v0092_authority_reclaim,
        v0093_membership_reclaim,
        v0094_allocation_reclaim,
        v0095_action_claim_reclaim,
        v0096_consent_reclaim,
        v0097_content_reclaim,
        v0098_finished_job_reclaim,
        v0099_acceptance_reclaim,
        v0100_closed_item_markers,
        v0101_session_markers,
        v0102_goal_markers,
        v0103_waiting_input_quarantine,
        v0104_deletion_coverage,
        v0105_restore_gate,
        v0106_restored_event_holds,
        v0107_administrator_recovery,
    ):
        with pytest.raises(RuntimeError):
            migration.downgrade()


def test_kinds_match_the_database_and_leave_out_the_four_rare_families() -> None:
    """Revocations, retention floors, deletion proofs and first bounds have no kind."""
    import re
    from typing import get_args

    from mycelial.services.migrations.versions import v0082_relay_reclaim as migration

    source = Path(migration.__file__).read_text()
    enum = source.split("CREATE TYPE control.relay_kind AS ENUM (")[1].split(");")[0]
    kinds = get_args(RelayKind.__value__ if hasattr(RelayKind, "__value__") else RelayKind)
    assert tuple(re.findall(r"'([a-z_]+)'", enum)) == kinds
    assert not {"revocation", "retention_floor", "deletion_publication", "first_bound"} & set(kinds)


def test_role_name_always_fits_postgresql() -> None:
    """PostgreSQL would silently cut a longer name, and two databases could collide."""
    from mycelial.services.database import relay_reclaim_role

    assert relay_reclaim_role("service_agent") == "service_agent_relay_reclaim"
    long = [relay_reclaim_role("a" * 62 + last) for last in "bc"]
    assert len(set(long)) == 2 and all(len(name) <= 63 for name in long)


@pytest.mark.parametrize("safety", [False, True])
def test_mandatory_relay_never_charges_the_peer(
    monkeypatch: pytest.MonkeyPatch, safety: bool
) -> None:
    """A stop must commit although its peer has no quota left."""
    charged: list[Any] = []
    peer, key = uuid4(), uuid4()
    monkeypatch.setattr(
        store_module, "charge", lambda _, amount, payload, **options: charged.append(options)
    )
    monkeypatch.setattr(
        store_module, "charge_publisher", lambda _, publisher, *rest: charged.append(publisher)
    )
    recorded: list[Any] = []
    connection = SimpleNamespace(execute=lambda _, values: recorded.append(values))
    store_module.charge_relay(
        cast(Any, connection), "delivery_change", key, RELAY, publisher=peer, safety=safety
    )
    assert charged == [{"safety": safety, "admission": False}, *([] if safety else [peer])]
    expected = {"kind": "delivery_change", "key": key, "amount": RELAY}
    assert recorded == [expected | {"publisher": None if safety else peer}]


def test_batch_stops_before_a_ninth_publisher() -> None:
    """The next scan starts at the first relay that did not fit."""
    items = tuple(_candidate(ordinal) for ordinal in range(1, 21))
    ledger = [(item.key, RELAY, UUID(int=item.ordinal)) for item in items]
    reclaimer = _reclaimer(ledger=ledger)
    chosen, cursor, net = reclaimer._choose(
        cast(Any, Rows(cast(Any, ledger))),
        "delivery_change",
        RelayPage(Path("/profile"), items, None),
    )
    assert [item.ordinal for item in chosen] == list(range(1, 9))
    assert cursor == 8
    # Eight relays are freed, and nine accounting relays record it: a net loss.
    assert net == 8 * RELAY - 9 * RELAY


def test_batch_that_frees_nothing_is_never_saved(monkeypatch: pytest.MonkeyPatch) -> None:
    """One relay pays only for its own accounting relay, so it waits for more."""
    family = Family("delivery_change", [RelayPage(Path("/profile"), (_candidate(1),), None)])
    reclaimer = _reclaimer(family)
    monkeypatch.setattr(reclaimer, "_saved", lambda: None)
    monkeypatch.setattr(reclaimer, "_save", lambda _: pytest.fail("saved"))
    monkeypatch.setattr(reclaimer, "_held", lambda *_: pytest.fail("asked custody"))
    reclaimer.reclaim_due()
    assert family.calls == [0]


def test_relays_that_custody_does_not_hold_are_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    """The scan passes them and comes back, without deleting any part of the batch."""
    items = tuple(_candidate(ordinal) for ordinal in range(1, 5))
    family = Family("delivery_change", [RelayPage(Path("/profile"), items, 4)])
    reclaimer = _reclaimer(family)
    monkeypatch.setattr(reclaimer, "_saved", lambda: None)
    monkeypatch.setattr(reclaimer, "_held", lambda _, chosen: list(chosen[1:]))
    monkeypatch.setattr(reclaimer, "_save", lambda _: pytest.fail("saved"))
    reclaimer.reclaim_due()
    assert family.calls == [0, 4]


@pytest.mark.parametrize("change", ["pending", "other_terminal", "missing", "outage"])
def test_custody_must_return_the_same_terminal_now(
    monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """A signed local receipt alone never allows a delete."""
    item = _candidate(1)

    class Client:
        """Answer as one custodian state."""

        def __init__(self, *_: Any, **__: Any) -> None:
            """Accept the profile and deadline."""

        def __enter__(self) -> Client:
            """Open nothing."""
            return self

        def __exit__(self, *_: object) -> None:
            """Close nothing."""

        def read_transaction(self, _: str) -> Any:
            """Return or refuse the transaction."""
            if change == "missing":
                raise ServiceFault("journal_not_found", 404)
            if change == "outage":
                raise ServiceFault("journal_unavailable")
            if change == "pending":
                return SimpleNamespace(state="pending", terminalReceipt=None)
            return SimpleNamespace(state="committed", terminalReceipt=object())

    monkeypatch.setattr(reclaim, "JournalClient", Client)
    if change == "outage":
        with pytest.raises(ServiceFault, match="journal_unavailable"):
            RelayReclaimer._held(Path("/profile"), [item])
    else:
        assert RelayReclaimer._held(Path("/profile"), [item]) == []


def test_saved_batch_finishes_before_any_new_selection(monkeypatch: pytest.MonkeyPatch) -> None:
    """While it can't finish, no other batch may start: custody has one open slot."""
    family = Family("delivery_change", [])
    reclaimer = _reclaimer(family)
    saved = reclaim._Batch(uuid4(), "delivery_change", (uuid4(),), ("0" * 64,))
    monkeypatch.setattr(reclaimer, "_saved", lambda: saved)

    def unavailable(batch: Any) -> None:
        assert batch is saved
        raise ServiceFault("journal_unavailable")

    monkeypatch.setattr(reclaimer, "_reclaim", unavailable)
    monkeypatch.setattr(reclaimer, "_abandon", lambda _: pytest.fail("abandoned in an outage"))
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        reclaimer.reclaim_due()
    assert family.calls == []


def test_each_poll_is_bounded_and_starts_at_another_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A family with endless pages can't starve the next one for ever."""
    pages = [RelayPage(Path("/profile"), (), ordinal) for ordinal in range(1, 100)]
    busy, quiet = Family("delivery_change", pages), Family("child_change", [])
    reclaimer = _reclaimer(busy, quiet)
    monkeypatch.setattr(reclaimer, "_saved", lambda: None)
    reclaimer.reclaim_due()
    assert (len(busy.calls), len(quiet.calls)) == (reclaim.MAX_BATCHES, 0)
    reclaimer.reclaim_due()
    assert len(quiet.calls) == 1


def test_only_families_with_their_own_delete_code_are_registered() -> None:
    """The reclaim loop may offer a kind only after its package landed."""
    from mycelial.services.store import ControlStore

    pools = SimpleNamespace(control=SimpleNamespace(), ordinary=SimpleNamespace())
    settings = SimpleNamespace(instance_id=str(INSTANCE))
    families = ControlStore(cast(Any, pools), cast(Any, settings)).relays.families
    assert [family.kind for family in families] == [
        "delivery_change",
        "accounting_change",
        "child_change",
        "action_change",
        "session_change",
        "worker_session",
        "authority",
        "fencing",
        "membership",
        "allocation",
        "allocation_claim",
        "allocation_closure",
        "allocation_task",
        "allocation_observation",
        "action_observation",
        "action_claim",
        "consent",
        "file_staging",
        "collection",
        "derived_collection",
        "task_derivation",
        "file_collection",
        "received_collection",
        "worker_stop",
        "worker_launch",
        "worker_checkpoint",
        "work_acceptance",
    ]


def test_a_few_superseded_accounting_relays_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each reclaim adds its own relay, so a short page offers nothing."""
    from mycelial.services import recovery_accounting_changes as accounting

    receipt = SimpleNamespace(transactionId="0" * 64)
    relay = SimpleNamespace(terminal=receipt, intent=receipt)
    capture = SimpleNamespace(
        active=lambda _: True,
        _profile=lambda _: SimpleNamespace(path=Path("/profile")),
        _validate_relay=lambda *_: relay,
    )
    family = accounting.AccountingRelays(cast(Any, capture))

    def page(count: int) -> RelayPage:
        rows = [
            {"change_id": uuid4(), "ordinal": index + 1, "family": "storage_usage", "seals": False}
            for index in range(count)
        ]
        result = SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: rows))
        connection = SimpleNamespace(execute=lambda *_: result)
        return family.page(cast(Any, connection), 0, 64)

    assert page(accounting.MIN_RECLAIM_RELAYS - 1).candidates == ()
    enough = page(accounting.MIN_RECLAIM_RELAYS)
    assert len(enough.candidates) == accounting.MIN_RECLAIM_RELAYS and enough.cursor is None
    assert not any(item.seals for item in enough.candidates)
    assert page(64).cursor == 64
    monkeypatch.setattr(capture, "active", lambda _: False)
    assert page(64).candidates == ()


@pytest.mark.parametrize("family", ["accounting", "action", "child", "delivery", "session"])
def test_publish_accepts_a_reclaimed_relay_and_refuses_another_terminal(
    monkeypatch: pytest.MonkeyPatch, family: str
) -> None:
    """Custody confirmed the change, so only a different stored terminal is a fault."""
    from importlib import import_module

    module = import_module(f"mycelial.services.recovery_{family}_changes")
    capture_type = "ActionChanges" if family == "action" else f"{family.capitalize()}Capture"
    receipt = SimpleNamespace(model_dump_json=lambda: "{}")
    profile = SimpleNamespace(path=Path("/profile"))
    client = SimpleNamespace(commit_intent=lambda *_: receipt)
    monkeypatch.setattr(module, "JournalClient", lambda *_, **__: nullcontext(client))
    connection = SimpleNamespace(execute=lambda *_: None)
    pool = SimpleNamespace(begin=lambda: nullcontext(connection))
    store = SimpleNamespace(pools=SimpleNamespace(control=pool))
    capture = getattr(module, capture_type)(store)
    capsule = SimpleNamespace(quotaChangeId=None, plan=SimpleNamespace(changeId=str(uuid4())))
    pending = SimpleNamespace(terminal=None, intent=None, capsule=capsule)
    stored: list[Any] = [None]
    if family == "action":
        # One reader serves both reads of an action relay: before and after custody.
        reads = itertools.count()
        monkeypatch.setattr(
            capture, "_exact", lambda *_: stored[0] if next(reads) % 2 else (profile, pending)
        )
    else:
        monkeypatch.setattr(capture, "_load_exact", lambda *_: (profile, pending))
        monkeypatch.setattr(capture, "_load", lambda *_: stored[0])
    capture.publish(uuid4())
    stored[0] = (profile, SimpleNamespace(terminal=object()))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.publish(uuid4())


def test_a_goal_relay_waits_for_its_earlier_relays() -> None:
    """A page that starts in the middle of a goal offers none of that goal."""
    from mycelial.services import recovery_accounting_changes as accounting

    receipt = SimpleNamespace(transactionId="0" * 64)
    capture = SimpleNamespace(
        active=lambda _: True,
        _profile=lambda _: SimpleNamespace(path=Path("/profile")),
        _validate_relay=lambda *_: SimpleNamespace(terminal=receipt, intent=receipt),
    )
    whole, middle = uuid4(), uuid4()
    rows = [
        {
            "change_id": uuid4(),
            "ordinal": 2 * index + offset,
            "family": "goals",
            "subject": subject,
            "earlier": index + offset,
            "seals": False,
        }
        for index in range(20)
        for offset, subject in ((0, whole), (1, middle))
    ]
    result = SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: rows))
    connection = SimpleNamespace(execute=lambda *_: result)
    page = accounting.AccountingRelays(cast(Any, capture)).page(cast(Any, connection), 0, 64)
    assert [item.key for item in page.candidates] == [
        row["change_id"] for row in rows if row["subject"] == whole
    ]
