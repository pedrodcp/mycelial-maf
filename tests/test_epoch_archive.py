"""Closed epochs move to an archive, and the custodian gives the same answers as before."""

from __future__ import annotations

import errno
import os
import shutil
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from mycelial.services import (
    recovery_journal_archive,
    recovery_journal_custodian,
)
from mycelial.services.recovery_journal import (
    REQUEST_DOMAIN,
    TERMINAL_RESERVE,
    CustodianSettings,
    RpcResponse,
    canonical,
    digest,
)
from mycelial.services.recovery_journal_custodian import JournalCustodian
from mycelial.services.settings import ServiceFault
from tests.test_epoch_rollover import _aborting, _Custody

pytestmark = pytest.mark.skipif(
    os.getuid() == 0, reason="custody refuses to run as root; the workflows use another user"
)


@pytest.fixture
def custody(tmp_path: Path) -> Iterator[_Custody]:
    root = tmp_path / "custody"
    root.mkdir()
    value = _Custody(root)
    try:
        yield value
    finally:
        value.custodian.close()


def _roll(custody: _Custody) -> None:
    custody.propose_next_epoch()
    custody.custodian._registry()


def _history(custody: _Custody) -> dict[str, tuple[Any, Any, Any]]:
    """Make three epochs with work inside an epoch, across epochs, aborted and still open."""
    known: dict[str, tuple[Any, Any, Any]] = {}

    def begin(name: str, generation: int) -> None:
        request, change = custody.fence(generation)
        known[name] = request, change, custody.reserve(request)

    def finish(name: str) -> None:
        request, change, receipt = known[name]
        known[name] = request, receipt, custody.commit(receipt, change)

    for number, name in enumerate(("crossing", "inside", "undone", "forever")):
        begin(name, number)
    finish("inside")
    _aborting(custody, known["undone"][2].recordHash)
    custody.custodian._registry()
    begin("second", 5)
    finish("crossing")
    for name in ("abortedIntents",):
        custody.registration.pop(name)
    _roll(custody)
    begin("third", 6)
    finish("second")
    return known


def _answers(custody: _Custody, known: dict[str, tuple[Any, Any, Any]]) -> dict[str, Any]:
    """Collect every answer that a rule or a reader can get from the ledger."""
    ledger = custody.custodian._ledgers[custody.stream]
    size = len(ledger.entries)
    entries = list(ledger.entries)
    holders = [value[1]["holderId"] for value in known.values() if isinstance(value[1], dict)]
    return {
        "entries": entries,
        "hashes": [ledger.entries.hash_at(number) for number in range(1, size + 1)],
        "found": [ledger.entries.by_hash(value.signed.recordHash) for value in entries],
        "transactions": {
            name: ledger.transactions.get(value[0].transactionId) for name, value in known.items()
        },
        "naming": [
            ledger.transactions.naming(identity)
            for identity in [
                custody.authority,
                *holders,
                *(value[0].transactionId for value in known.values()),
            ]
        ],
        "open": ledger.transactions.open(),
        "complete": ledger.transactions.complete_at(size),
        "scopes": ledger.scopes,
        "link": ledger.link,
        "base": ledger.checkpoint_base,
        "anchor": ledger.anchor,
    }


def _with_archive(custody: _Custody, limit: int = 16777216) -> None:
    custody.archive = limit
    custody.restart()


def _files(root: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_the_archive_changes_no_answer(custody: _Custody) -> None:
    known = _history(custody)
    before = _answers(custody, known)
    live = custody.custodian._ledgers[custody.stream].held
    _with_archive(custody)
    for _ in range(2):
        assert _answers(custody, known) == before
        ledger = custody.custodian._ledgers[custody.stream]
        # Three records of epoch 3 stay, and the two intents that were open before it.
        assert (ledger.held, ledger.carried) == (5, 2) and live > 10
        names = {path.name for path in (custody.root / "segments").glob("*.jsonl")}
        assert names == {f"{custody.stream}.3.00000001.jsonl"}
        custody.restart()
    archived = list((custody.root / "archive").iterdir())
    assert len(archived) == 4
    assert {stat.S_IMODE(path.stat().st_mode) for path in archived} == {0o400}


def test_an_archived_id_stays_spent_and_an_old_intent_can_end(custody: _Custody) -> None:
    known = _history(custody)
    _with_archive(custody)
    request, receipt, terminal = known["inside"]
    assert custody.reserve(request) == receipt
    changed = request.model_copy(update={"bindingSha256": "c" * 64})
    with pytest.raises(ServiceFault, match="journal_conflict"):
        custody.reserve(changed)
    # The identity of a settled intent is free, as before the archive.
    assert custody.reserve(known["undone"][0]).epoch == 3
    request, change, receipt = known["forever"]
    ended = custody.commit(receipt, change)
    assert ended.epoch == 3
    _roll(custody)
    ledger = custody.custodian._ledgers[custody.stream]
    found = ledger.transactions[request.transactionId]
    assert found.terminal is not None and found.terminal.receipt == ended
    assert found.intent.receipt == receipt and custody.reserve(request) == receipt
    assert terminal.epoch == 1


def test_archived_records_do_not_count_toward_the_live_limit(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch
) -> None:
    _history(custody)
    ledger = custody.custodian._ledgers[custody.stream]
    # Each open intent keeps the place of its terminal record.
    full = ledger.held + ledger.transactions.unresolved
    monkeypatch.setattr(recovery_journal_custodian, "MAX_RECORDS", full)
    with pytest.raises(ServiceFault, match="journal_capacity_exceeded"):
        custody.reserve(custody.fence(9)[0])
    _with_archive(custody)
    custody.reserve(custody.fence(9)[0])
    # A restart applies the same limit to the records that it loads.
    monkeypatch.setattr(recovery_journal_custodian, "MAX_RECORDS", 5)
    custody.custodian.close()
    with pytest.raises(ServiceFault, match="journal_capacity_exceeded"):
        custody.open()


def test_custody_accepts_only_a_history_that_a_restore_can_read(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch
) -> None:
    _history(custody)
    _with_archive(custody)
    ledger = custody.custodian._ledgers[custody.stream]
    full = len(ledger.entries) + ledger.transactions.unresolved
    monkeypatch.setattr(recovery_journal_custodian, "MAX_HISTORY_RECORDS", full + 1)
    with pytest.raises(ServiceFault, match="journal_capacity_exceeded"):
        custody.reserve(custody.fence(9)[0])
    monkeypatch.setattr(recovery_journal_custodian, "MAX_HISTORY_RECORDS", full + 2)
    receipt = custody.reserve(custody.fence(9)[0])
    # The archived segments count toward the size too, and a restart finds the same size.
    segments = [path for path in custody.root.rglob("*.jsonl") if path.parent.name != "baselines"]
    assert ledger.size == sum(path.stat().st_size for path in segments)
    custody.restart()
    ledger = custody.custodian._ledgers[custody.stream]
    assert ledger.size == sum(path.stat().st_size for path in segments)
    monkeypatch.setattr(recovery_journal_custodian, "MAX_HISTORY_RECORDS", full + 9)
    need = ledger.size + (ledger.transactions.unresolved + 1) * TERMINAL_RESERVE
    monkeypatch.setattr(recovery_journal_custodian, "MAX_HISTORY_BYTES", need)
    with pytest.raises(ServiceFault, match="journal_capacity_exceeded"):
        custody.reserve(custody.fence(9)[0])
    monkeypatch.setattr(recovery_journal_custodian, "MAX_HISTORY_BYTES", need + 4096)
    assert custody.reserve(custody.fence(9)[0]).sequence == receipt.sequence + 1


def test_a_page_holds_as_many_records_as_fit_in_one_frame(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch
) -> None:
    _history(custody)
    _with_archive(custody)
    ledger = custody.custodian._ledgers[custody.stream]
    total = len(ledger.entries)

    def page(count: int) -> tuple[int, int]:
        request, source = custody.request("records", "reader", afterSequence=0, limit=count)
        result = custody.custodian._records(request, source, ledger)
        frame = RpcResponse(
            requestHash=digest(REQUEST_DOMAIN, request),
            keyId="record-1",
            result=result,
            signature="A" * 88,
        )
        return len(result.records), len(canonical(frame))

    sizes = [page(count)[1] for count in range(1, total + 1)]
    request, source = custody.request("records", "reader", afterSequence=0, limit=64)
    for count, size in enumerate(sizes, 1):
        # One byte decides if the last record is still in the page.
        for limit, expected in ((size, count), (size - 1, count - 1)):
            with monkeypatch.context() as patch:
                patch.setattr(recovery_journal_custodian, "MAX_FRAME", limit)
                if expected:
                    found = custody.custodian._records(request, source, ledger)
                    assert len(found.records) == expected
                else:
                    with pytest.raises(ServiceFault, match="journal_capacity_exceeded"):
                        custody.custodian._records(request, source, ledger)


class _Stop(BaseException):
    """End the process at one exact step."""


_STEPS = ("fsync", "rename", "replace", "unlink", "fchmod", "open", "close")


def _stop_at(patch: pytest.MonkeyPatch, step: int) -> None:
    count = 0

    def wrap(name: str) -> None:
        real = getattr(os, name)

        def run(*args: Any, **kwargs: Any) -> Any:
            nonlocal count
            count += 1
            if count == step:
                raise _Stop
            return real(*args, **kwargs)

        patch.setattr(os, name, run)

    for name in _STEPS:
        wrap(name)


def test_a_stop_at_any_step_of_the_move_continues(
    custody: _Custody, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    known = _history(custody)
    before = _answers(custody, known)
    custody.custodian.close()
    custody.archive = 16777216
    source, step, interrupted = custody.root, 0, 0
    while True:
        step += 1
        custody.root = tmp_path / f"step-{step}"
        shutil.copytree(source, custody.root)
        custody.save()
        with monkeypatch.context() as patch:
            patch.setattr(JournalCustodian, "_archive_closed", lambda *_: None)
            custody.custodian = custody.open()
        custody.custodian._unarchived.add(custody.stream)
        stopped = False
        with monkeypatch.context() as patch:
            _stop_at(patch, step)
            try:
                custody.custodian._registry()
            except _Stop:
                stopped = True
        if stopped:
            interrupted += 1
            custody.restart()
        assert _answers(custody, known) == before, step
        assert len(list((custody.root / "archive").iterdir())) == 4, step
        assert len(list((custody.root / "segments").glob("*.jsonl"))) == 1, step
        custody.custodian.close()
        shutil.rmtree(custody.root)
        if not stopped:
            break
    custody.root = source
    custody.save()
    custody.archive = 0
    custody.custodian = custody.open()
    assert interrupted > 60


def _archived(custody: _Custody) -> list[Path]:
    root = custody.root
    return sorted([*(root / "archive").iterdir(), *(root / "anchors").glob("*.archive.json")])


@pytest.mark.parametrize("number", range(6))
@pytest.mark.parametrize("change", ["missing", "changed", "shorter", "writable"])
def test_a_missing_or_changed_file_refuses_to_start(
    custody: _Custody, number: int, change: str
) -> None:
    _history(custody)
    _with_archive(custody)
    custody.custodian.close()
    paths = _archived(custody)
    assert len(paths) == 6
    path, mode = paths[number], stat.S_IMODE(paths[number].stat().st_mode)
    content = path.read_bytes()
    path.chmod(0o600)
    if change == "missing":
        path.unlink()
    elif change == "writable":
        path.chmod(0o640)
    else:
        middle = len(content) // 2
        path.write_bytes(
            content[:-1]
            if change == "shorter"
            else content[:middle] + bytes([content[middle] ^ 1]) + content[middle + 1 :]
        )
        path.chmod(mode)
    with pytest.raises(ServiceFault, match="journal_(unavailable|identity_mismatch)"):
        custody.open()


@pytest.mark.parametrize("change", ["extra", "setting"])
def test_an_extra_file_or_a_lost_setting_refuses_to_start(custody: _Custody, change: str) -> None:
    _history(custody)
    _with_archive(custody)
    custody.custodian.close()
    if change == "extra":
        extra = custody.root / "archive" / f"{custody.stream}.1.00000002.jsonl"
        extra.write_bytes(b"{}\n")
        extra.chmod(0o400)
    else:
        custody.archive = 0
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.open()


@pytest.mark.parametrize("other", ["epoch", "scopes"])
def test_another_or_unsigned_manifest_is_refused(custody: _Custody, other: str) -> None:
    _history(custody)
    _with_archive(custody)
    custody.custodian.close()
    first, second = sorted((custody.root / "anchors").glob("*.archive.json"))
    first.write_bytes(
        second.read_bytes()
        if other == "epoch"
        else first.read_bytes().replace(b'"scopes":["fencing"]', b'"scopes":[]')
    )
    with pytest.raises(ServiceFault, match="journal_(unavailable|identity_mismatch)"):
        custody.open()


def test_a_record_that_changes_later_is_not_returned(custody: _Custody) -> None:
    known = _history(custody)
    _with_archive(custody)
    path = custody.root / "archive" / f"{custody.stream}.1.00000001.jsonl"
    path.chmod(0o600)
    path.write_bytes(path.read_bytes().replace(b'"fencing"', b'"fencinG"'))
    path.chmod(0o400)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.reserve(known["inside"][0])


def test_a_full_archive_stops_no_work(
    custody: _Custody, capsys: pytest.CaptureFixture[str]
) -> None:
    known = _history(custody)
    before = _answers(custody, known)
    _with_archive(custody, limit=1024)
    assert capsys.readouterr().err == "journal_archive_deferred\n"
    assert _answers(custody, known) == before
    assert list((custody.root / "archive").iterdir()) == []
    custody.reserve(custody.fence(9)[0])
    # The live request path does not repeat the refused move.
    assert capsys.readouterr().err == ""
    _with_archive(custody)
    assert len(list((custody.root / "archive").iterdir())) == 4


def test_a_disk_error_before_the_manifest_stops_no_work(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    known = _history(custody)
    before = _answers(custody, known)
    finish = recovery_journal_archive.ArchiveDirectory.finish

    def full(self: Any, partial: str, name: str) -> None:
        if name.endswith(".sqlite"):
            raise OSError(errno.ENOSPC, "full")
        finish(self, partial, name)

    with monkeypatch.context() as patch:
        patch.setattr(recovery_journal_archive.ArchiveDirectory, "finish", full)
        _with_archive(custody)
    assert capsys.readouterr().err == "journal_archive_deferred\n"
    assert list((custody.root / "archive").iterdir()) == []
    assert _answers(custody, known) == before


def test_no_later_step_changes_or_removes_an_archived_epoch(custody: _Custody) -> None:
    _history(custody)
    _with_archive(custody)
    archived = _files(custody.root / "archive")
    for number in range(2):
        custody.reserve(custody.fence(20 + number)[0])
        _roll(custody)
        custody.restart()
        present = _files(custody.root / "archive")
        assert len(present) == len(archived) + 2 * (number + 1)
        assert {name: present[name] for name in archived} == archived


@pytest.mark.parametrize(
    "change",
    [
        {"archiveDirectory": None},
        {"archiveBytes": 0},
        {"archiveDirectory": "relative"},
        {"archiveDirectory": "{root}/segments/archive"},
        {"archiveDirectory": "{root}/anchors"},
        {"archiveDirectory": "{root}/baselines"},
        {"archiveDirectory": "{root}"},
    ],
)
def test_the_archive_needs_its_own_directory_and_limit(
    custody: _Custody, change: dict[str, Any]
) -> None:
    _with_archive(custody)
    values = custody.custodian.config.model_dump()
    for name, value in change.items():
        values[name] = value.format(root=custody.root) if isinstance(value, str) else value
    with pytest.raises(ValueError, match="journal_"):
        CustodianSettings.model_validate(values)
