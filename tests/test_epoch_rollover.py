"""A new epoch continues one signed history and never renews a spent identity."""

from __future__ import annotations

import base64
import hashlib
import json
import os
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import replace
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from pydantic import ValidationError

from mycelial.services import recovery_journal_custodian, restore_journal, restore_replay
from mycelial.services.recovery_baseline import (
    STATE_DOMAIN,
    FencedBaseline,
    read_fenced_baseline,
)
from mycelial.services.recovery_epoch_operator import (
    Settlement,
    linked_profile,
    propose_rollover,
    release_source_fence,
)
from mycelial.services.recovery_journal import (
    CHECKPOINT_RESERVE,
    TERMINAL_RESERVE,
    AppendReceipt,
    AuthorityRef,
    BaselineFence,
    BaselineHeader,
    BaselineManifest,
    ClientProfile,
    CoverageLostRpcRequest,
    CoverageState,
    CustodianSettings,
    EntityRef,
    EpochOpenData,
    EpochSealData,
    FenceCapsule,
    IntentRequest,
    JournalCheckpoint,
    OperatorRegistry,
    RecordPage,
    RpcRequest,
    TransactionState,
    canonical,
    child_change_transaction_id,
    covered_by,
    verify_append_receipt,
)
from mycelial.services.recovery_journal_custodian import COVERAGE_LOST_BYTES, JournalCustodian
from mycelial.services.restore_records import SUPPORTED_CATALOGS, SUPPORTED_FAMILIES
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.skipif(
    os.getuid() == 0, reason="custody refuses to run as root; the workflows use another user"
)
ZERO = "0" * 64


def _public(key: Ed25519PrivateKey) -> str:
    return base64.b64encode(key.public_key().public_bytes_raw()).decode()


class _Custody:
    """Drive the real custodian state machine on private local directories."""

    def __init__(self, root: Path, *, archive: bool = False) -> None:
        self.root, self.authority = root, str(uuid4())
        self.archive = 16777216 if archive else 0
        self.total = TERMINAL_RESERVE * 8
        self.stream, self.service, self.reader = str(uuid4()), str(uuid4()), str(uuid4())
        self.keys = {name: Ed25519PrivateKey.generate() for name in ("record", "checkpoint")}
        sources = [
            {
                "serviceId": service,
                "uid": os.getuid() + offset,
                "keyId": f"{role}-1",
                "publicKey": _public(Ed25519PrivateKey.generate()),
                "role": role,
                "scopes": ["fencing"],
                "state": "active",
            }
            for offset, role, service in (
                (1, "producer", self.service),
                (2, "reader", self.reader),
            )
        ]
        for name in ("segments", "anchors", "baselines", "archive"):
            (root / name).mkdir(mode=0o700)
        for name, key in self.keys.items():
            self._write(f"{name}.key", base64.b64encode(key.private_bytes_raw()))
        self.registry: dict[str, Any] = {
            "version": 1,
            "registryRevision": 1,
            "authorities": [
                {
                    "authorityRef": {"kind": "agent", "id": self.authority},
                    "streamId": self.stream,
                    "activeEpoch": 1,
                    "recordKeys": [self._key("record")],
                    "checkpointKeys": [self._key("checkpoint")],
                    "sources": sources,
                    "minimumCheckpointRevision": 0,
                    "minimumHeadSequence": 0,
                    "minimumHeadHash": ZERO,
                }
            ],
        }
        self.closing = 0
        self.save()
        self.custodian = self.open()

    def _key(self, name: str) -> dict[str, str]:
        return {"keyId": f"{name}-1", "publicKey": _public(self.keys[name]), "state": "active"}

    def _write(self, name: str, content: bytes) -> None:
        path = self.root / name
        path.write_bytes(content)
        path.chmod(0o600)

    @property
    def registration(self) -> dict[str, Any]:
        return cast(dict[str, Any], self.registry["authorities"][0])

    def save(self) -> None:
        self._write("registry.json", json.dumps(self.registry).encode())

    def open(self) -> JournalCustodian:
        return JournalCustodian(
            CustodianSettings(
                version=1,
                socketPath="/tmp/unused.sock",  # noqa: S108 - the socket is never opened.
                custodianUid=os.getuid(),
                socketGroup=os.getgid(),
                storageDirectory=str(self.root / "segments"),
                anchorDirectory=str(self.root / "anchors"),
                registryFile=str(self.root / "registry.json"),
                recordKeyFile=str(self.root / "record.key"),
                recordKeyId="record-1",
                checkpointKeyFile=str(self.root / "checkpoint.key"),
                checkpointKeyId="checkpoint-1",
                totalBytes=self.total,
                segmentBytes=1048576,
                maximumConnections=1,
                requestSeconds=1,
                baselineDirectory=str(self.root / "baselines"),
                baselineBytes=1048576,
                archiveDirectory=str(self.root / "archive") if self.archive else None,
                archiveBytes=self.archive,
            )
        )

    def restart(self) -> None:
        self.custodian.close()
        self.custodian = self.open()

    def request(
        self, operation: str, role: str = "producer", **values: Any
    ) -> tuple[RpcRequest, Any]:
        """Name the exact source of the live registry."""
        registry = self.custodian._registry()
        registration = registry.authorities[0]
        source = next(value for value in registration.sources if value.role == role)
        request = RpcRequest(
            authorityRef=registration.authorityRef,
            streamId=self.stream,
            epoch=registration.activeEpoch,
            registryRevision=registry.registryRevision,
            serviceId=source.serviceId,
            keyId=source.keyId,
            operation=cast(Any, operation),
            **values,
        )
        return request, source

    def call(self, operation: str, role: str = "producer", **values: Any) -> Any:
        """Execute one operation for that source."""
        request, source = self.request(operation, role, **values)
        return self.custodian._execute(request, source, self.custodian._ledgers[self.stream])

    def fence(self, generation: int) -> tuple[IntentRequest, dict[str, Any]]:
        change: dict[str, Any] = {
            "kind": "coordinator_fenced",
            "beforeGeneration": generation,
            "afterGeneration": generation + 1,
            "holderId": str(uuid4()),
        }
        request = IntentRequest(
            transactionId=str(uuid4()),
            bindingSha256=hashlib.sha256(rfc8785.dumps(change)).hexdigest(),
            scopes=["fencing"],
            entities=[EntityRef(family="coordinator", id=self.authority)],
        )
        return request, change

    def reserve(self, request: IntentRequest) -> AppendReceipt:
        return cast(AppendReceipt, self.call("reserve", intent=request))

    def commit(self, receipt: AppendReceipt, change: dict[str, Any]) -> AppendReceipt:
        capsule = FenceCapsule(intentHash=receipt.recordHash, **change)
        return cast(AppendReceipt, self.call("commit", receipt=receipt, capsule=capsule))

    def register_baseline(self) -> None:
        """Write a genuine minimal artifact at the present head and register its bytes."""
        checkpoint = self.call("checkpoint", role="reader", challenge="e" * 64)
        schema, catalogue = list(SUPPORTED_CATALOGS.items())[-1]
        header = BaselineHeader(
            enrollmentId=str(uuid4()),
            authorityRef=AuthorityRef(kind="agent", id=self.authority),
            streamId=self.stream,
            epoch=checkpoint.epoch,
            headSequence=checkpoint.headSequence,
            headHash=checkpoint.headHash,
            checkpointRevision=checkpoint.checkpointRevision,
            schemaRevision=schema,
            tableSetVersion=f"agent-{catalogue}",
            fence=BaselineFence(databaseSha256="b" * 64, fencedAt="2026-12-29T00:00:00+00:00"),
        )
        prefix = rfc8785.dumps({"kind": "baseline_header", "header": header.model_dump()}) + b"\n"
        record: dict[str, Any] = {
            "singleton": True,
            "instance_id": self.authority,
            "kind": "agent",
            "owner_id": str(uuid4()),
            "network_id": str(uuid4()),
        }
        row = rfc8785.dumps({"family": "instance", "record": record}) + b"\n"
        manifest = BaselineManifest(
            **header.model_dump(),
            rows=1,
            recordBytes=len(prefix + row),
            recordsSha256=hashlib.sha256(prefix + row).hexdigest(),
            stateRoot=hashlib.sha256(STATE_DOMAIN + row).hexdigest(),
            familyCounts={family: int(family == "instance") for family in SUPPORTED_FAMILIES},
        )
        trailer: dict[str, Any] = {"kind": "baseline_manifest", "manifest": manifest.model_dump()}
        content = prefix + row + rfc8785.dumps(trailer) + b"\n"
        sha256 = hashlib.sha256(content).hexdigest()
        self._write(f"baselines/{sha256}.baseline.jsonl", content)
        assert read_fenced_baseline(self.root / f"baselines/{sha256}.baseline.jsonl")
        self.closing = checkpoint.checkpointRevision
        self.registration["baseline"] = {
            "fileSha256": sha256,
            "fileBytes": len(content),
            "manifest": manifest.model_dump(),
        }

    def propose_next_epoch(self) -> None:
        self.register_baseline()
        self.registration.setdefault("firstEpoch", self.registration["activeEpoch"])
        self.registration["activeEpoch"] += 1
        self.registration["closingCheckpointRevision"] = self.closing
        self.registry["registryRevision"] += 1
        self.save()

    def records(self) -> list[Any]:
        return [entry.signed.record for entry in self.custodian._ledgers[self.stream].entries]


@pytest.fixture(params=[False, True], ids=["live", "archived"])
def custody(tmp_path: Path, request: pytest.FixtureRequest) -> Any:
    """Run each case also with an archive, because it must change no answer."""
    value = _Custody(tmp_path, archive=request.param)
    try:
        yield value
    finally:
        value.custodian.close()


def _pending_and_committed(custody: _Custody) -> tuple[Any, Any]:
    first, second = custody.fence(0), custody.fence(1)
    pending = custody.reserve(first[0])
    receipt = custody.reserve(second[0])
    return (first, pending), (second, receipt, custody.commit(receipt, second[1]))


def test_rollover_links_the_seal_the_baseline_and_the_open_intents(custody: _Custody) -> None:
    (first, pending), (second, receipt, terminal) = _pending_and_committed(custody)
    before = custody.call("checkpoint", role="reader", challenge="c" * 64)
    custody.propose_next_epoch()
    after = custody.call("checkpoint", role="reader", challenge="d" * 64)

    *_, seal, opening = custody.records()
    assert isinstance(seal.data, EpochSealData) and isinstance(opening.data, EpochOpenData)
    assert (seal.epoch, opening.epoch, opening.firstEpoch) == (1, 2, 1)
    assert seal.data.link == opening.data.link
    assert seal.data.link.baselineHash == custody.registration["baseline"]["fileSha256"]
    assert seal.data.link.baselineHeadSequence == terminal.sequence
    assert seal.data.link.unresolvedCount == 1
    assert opening.sequence == seal.sequence + 1 == terminal.sequence + 2
    # Floors continue. A seal grants no coverage and settles no intent.
    assert after.epoch == 2 and after.checkpointRevision == before.checkpointRevision + 2
    assert after.headSequence == opening.sequence and after.unresolvedCount == 1
    assert after.coverageScopes == [] and after.stateRoot is None

    # Exact retries return the first receipts. Other content is refused.
    assert custody.reserve(second[0]) == receipt
    assert custody.commit(receipt, second[1]) == terminal
    assert custody.reserve(first[0]) == pending
    with pytest.raises(ServiceFault, match="journal_conflict"):
        custody.reserve(first[0].model_copy(update={"bindingSha256": "f" * 64}))
    # The carried intent takes its late terminal in the new epoch.
    late = custody.commit(pending, first[1])
    assert (pending.epoch, late.epoch) == (1, 2)
    state = custody.call("transaction", transactionId=first[0].transactionId)
    assert isinstance(state, TransactionState) and state.state == "committed"

    custody.restart()
    assert custody.call("transaction", transactionId=first[0].transactionId) == state
    page = custody.call("records", role="reader", afterSequence=0, limit=64)
    assert isinstance(page, RecordPage)
    assert [item.record.epoch for item in page.records] == [1] * 5 + [2] * 2
    names = {path.name for path in (custody.root / "anchors").iterdir()}
    assert {f"{custody.stream}.{epoch}.anchor.json" for epoch in (1, 2)} <= names


def test_a_baseline_of_the_closed_epoch_can_open_the_next_one(custody: _Custody) -> None:
    _pending_and_committed(custody)
    custody.register_baseline()
    custody.registry["registryRevision"] += 1
    custody.save()
    custody.custodian._registry()
    # Nothing was appended after its fence, so the same bytes still prove the head.
    custody.registration.update(
        firstEpoch=1, activeEpoch=2, closingCheckpointRevision=custody.closing
    )
    custody.registry["registryRevision"] += 1
    custody.save()
    assert custody.call("checkpoint", role="reader", challenge="c" * 64).epoch == 2
    # The next rollover needs a baseline of epoch 2 and refuses this one.
    custody.registration["activeEpoch"] = 3
    with pytest.raises(ValidationError, match="baseline_identity_mismatch"):
        OperatorRegistry.model_validate(custody.registry)


def _aborting(custody: _Custody, *hashes: str) -> None:
    custody.propose_next_epoch()
    custody.registration["abortedIntents"] = sorted(hashes)
    custody.save()


def test_a_rolled_back_intent_is_settled_and_its_identity_can_be_used_again(
    custody: _Custody,
) -> None:
    (first, pending), _ = _pending_and_committed(custody)
    carried = custody.reserve(custody.fence(4)[0])
    before = custody.call("checkpoint", role="reader", challenge="b" * 64)
    _aborting(custody, pending.recordHash)
    after = custody.call("checkpoint", role="reader", challenge="c" * 64)
    seal = custody.records()[-2]
    assert seal.data.abortedIntents == [pending.recordHash]
    assert (before.unresolvedCount, seal.data.link.unresolvedCount) == (2, 1)
    assert (after.unresolvedCount, after.completeThrough) == (1, carried.sequence - 1)
    # The old receipt can never commit. A new attempt needs a new intent.
    with pytest.raises(ServiceFault, match="journal_not_found"):
        custody.commit(pending, first[1])
    again = custody.reserve(first[0])
    assert again.transactionId == pending.transactionId and again.sequence > seal.sequence
    with pytest.raises(ServiceFault, match="journal_conflict"):
        custody.commit(pending, first[1])
    terminal = custody.commit(again, first[1])
    custody.restart()
    assert custody.commit(again, first[1]) == terminal
    assert custody.call("checkpoint", role="reader", challenge="d" * 64).unresolvedCount == 1


def test_the_seal_and_the_opening_name_the_same_closed_gaps(custody: _Custody) -> None:
    _pending_and_committed(custody)
    custody.propose_next_epoch()
    gaps = {"count": 2, "sha256": "a" * 64}
    custody.registration["closedGaps"] = gaps
    custody.save()
    assert custody.call("checkpoint", role="reader", challenge="c" * 64).epoch == 2
    seal, opening = custody.records()[-2:]
    assert seal.data.link == opening.data.link
    assert opening.data.link.closedGaps.model_dump() == gaps
    custody.restart()
    # A single epoch has no baseline link that could replace a gap.
    for name in ("firstEpoch", "abortedIntents"):
        custody.registration.pop(name, None)
    with pytest.raises(ValidationError):
        OperatorRegistry.model_validate(custody.registry)


def test_only_an_open_intent_of_the_closing_epoch_can_be_settled(custody: _Custody) -> None:
    (_, pending), (_, committed, _) = _pending_and_committed(custody)
    _aborting(custody, committed.recordHash)
    for wrong in ("f" * 64, None):
        with pytest.raises(ServiceFault, match="journal_unavailable"):
            custody.custodian._registry()
        assert all(record.phase != "epoch_seal" for record in custody.records())
        custody.registration["abortedIntents"] = [wrong] if wrong else []
        custody.save()
    # The refusals changed no floor, so the same revision can be corrected.
    assert custody.call("checkpoint", role="reader", challenge="c" * 64).unresolvedCount == 1
    # This intent is carried now. Its gap can be closed, so no proof remains.
    _aborting(custody, pending.recordHash)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.custodian._registry()


def test_the_restore_reader_agrees_with_the_settled_intents(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch
) -> None:
    (first, pending), _ = _pending_and_committed(custody)
    carried = custody.reserve(custody.fence(4)[0])
    at_baseline = [pending.recordHash, carried.recordHash]
    _aborting(custody, pending.recordHash)
    read = partial(custody.call, role="reader")
    client = SimpleNamespace(
        read_checkpoint=lambda challenge: read("checkpoint", challenge=challenge),
        iter_records=lambda after_sequence, limit: iter(
            read("records", afterSequence=after_sequence, limit=limit).records
        ),
    )
    again = None
    for _ in range(2):
        # The second round has a new intent with the identity of the settled one.
        checkpoint = client.read_checkpoint("a" * 64)
        registration = OperatorRegistry.model_validate(custody.registry).authorities[0]
        assert registration.baseline is not None
        baseline = SimpleNamespace(
            manifest=registration.baseline.manifest, file_sha256=registration.baseline.fileSha256
        )
        profile = _profile(
            custody,
            epoch=2,
            firstEpoch=1,
            minimumHeadSequence=baseline.manifest.headSequence,
            minimumHeadHash=baseline.manifest.headHash,
        )
        custody._write("profile.json", canonical(profile))
        monkeypatch.setattr(restore_journal, "JournalClient", lambda *_: nullcontext(client))
        monkeypatch.setattr(
            restore_replay,
            "fetch_current_baseline",
            lambda *_, found=(checkpoint, baseline), **__: SimpleNamespace(
                checkpoint=found[0], baseline=found[1]
            ),
        )
        snapshot = restore_replay.read_recovery_snapshot(
            custody.root / "profile.json", custody.root
        )
        assert [signed.recordHash for signed in snapshot.pending_at_baseline] == at_baseline
        open_now = [signed.recordHash for signed in snapshot.pending_now]
        assert open_now == [carried.recordHash, *([again.recordHash] if again else [])]
        again = again or custody.reserve(first[0])


def test_a_second_rollover_keeps_the_first_epoch(custody: _Custody) -> None:
    (first, pending), _ = _pending_and_committed(custody)
    for epoch in (2, 3):
        custody.propose_next_epoch()
        assert custody.call("checkpoint", role="reader", challenge="c" * 64).epoch == epoch
    custody.restart()
    assert custody.reserve(first[0]) == pending
    assert {record.firstEpoch for record in custody.records() if record.epoch == 3} == {1}
    assert custody.call("checkpoint", role="reader", challenge="d" * 64).checkpointRevision == 5


def _record_after_fence(custody: _Custody) -> None:
    # The registry still names epoch 1 while a record arrives after the capture.
    proposed = (custody.root / "registry.json").read_bytes()
    current = json.loads(proposed)
    registration = current["authorities"][0]
    current["registryRevision"] -= 1
    registration["activeEpoch"] = 1
    for name in ("firstEpoch", "baseline", "closingCheckpointRevision"):
        del registration[name]
    custody._write("registry.json", json.dumps(current).encode())
    custody.reserve(custody.fence(5)[0])
    custody._write("registry.json", proposed)


def _skip_epoch(custody: _Custody) -> None:
    # Keep the document itself valid, so the refusal comes from the retained floor.
    registration = custody.registration
    registration["activeEpoch"] = 3
    registration["baseline"]["manifest"]["epoch"] = 2
    custody.save()


def _other_first(custody: _Custody) -> None:
    custody.registration["firstEpoch"] = None
    del custody.registration["closingCheckpointRevision"]
    custody.registration["baseline"]["manifest"]["epoch"] = 2
    custody.save()


def _other_stream(custody: _Custody) -> None:
    stream = str(uuid4())
    custody.registration["streamId"] = stream
    custody.registration["baseline"]["manifest"]["streamId"] = stream
    custody.save()


@pytest.mark.parametrize(
    ("change", "code"),
    [
        (_record_after_fence, "journal_unavailable"),
        (_skip_epoch, "journal_epoch_mismatch"),
        (_other_first, "journal_epoch_mismatch"),
        (_other_stream, "journal_epoch_mismatch"),
    ],
)
def test_refused_rollover_writes_no_boundary(
    custody: _Custody, change: Callable[[_Custody], None], code: str
) -> None:
    _pending_and_committed(custody)
    custody.propose_next_epoch()
    change(custody)
    for _ in range(2):
        with pytest.raises(ServiceFault, match=code):
            custody.custodian._registry()
        assert all(record.phase != "epoch_seal" for record in custody.records())
    assert not list((custody.root / "segments").glob("*.2.*"))


def test_an_old_epoch_cannot_return(custody: _Custody) -> None:
    _pending_and_committed(custody)
    earlier = (custody.root / "registry.json").read_bytes()
    custody.propose_next_epoch()
    custody.custodian._registry()
    old = json.loads(earlier)
    old["registryRevision"] = custody.registry["registryRevision"] + 1
    custody._write("registry.json", json.dumps(old).encode())
    with pytest.raises(ServiceFault, match="journal_epoch_mismatch"):
        custody.custodian._registry()


def test_a_first_epoch_needs_a_retained_history(tmp_path: Path) -> None:
    custody = _Custody(tmp_path)
    try:
        custody.custodian._registry()
        custody.propose_next_epoch()
        custody.custodian.close()
        # Fresh empty storage may not adopt a registry that claims an older history.
        for name in ("segments", "anchors"):
            for path in (tmp_path / name).iterdir():
                path.unlink()
        with pytest.raises(ServiceFault, match="journal_epoch_mismatch"):
            custody.open()
    finally:
        custody.custodian.close()


@pytest.mark.parametrize("boundary", [0, 1])
def test_interrupted_rollover_continues_from_its_last_durable_record(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch, boundary: int
) -> None:
    (first, pending), _ = _pending_and_committed(custody)
    custody.propose_next_epoch()
    append, calls = JournalCustodian._append, 0

    def interrupt(self: JournalCustodian, *args: Any, **kwargs: Any) -> None:
        nonlocal calls
        calls += 1
        if calls > boundary:
            raise OSError
        append(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(JournalCustodian, "_append", interrupt)
        with pytest.raises(OSError):
            custody.custodian._registry()
    # The same process cannot serve again after an uncertain boundary.
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.custodian._registry()
    if boundary:
        # A later unrelated revision must not change the opening of the sealed epoch.
        custody.registry["registryRevision"] += 1
        custody.save()
    custody.restart()
    phases = [record.phase for record in custody.records()]
    assert phases[-2:] == ["epoch_seal", "epoch_open"] and phases.count("epoch_seal") == 1
    assert custody.reserve(first[0]) == pending


@pytest.mark.parametrize("name", ["anchors/{}.1.anchor.json", "segments/{}.1.00000001.jsonl"])
def test_lost_closed_epoch_refuses_to_start(custody: _Custody, name: str) -> None:
    _pending_and_committed(custody)
    custody.propose_next_epoch()
    custody.custodian._registry()
    custody.custodian.close()
    if custody.archive:
        name = name.replace("segments/", "archive/")
    (custody.root / name.format(custody.stream)).unlink()
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.open()


def _remove_epoch(custody: _Custody, epoch: int) -> None:
    custody.custodian.close()
    for name in ("segments", "anchors"):
        for path in (custody.root / name).glob(f"{custody.stream}.{epoch}.*"):
            path.unlink()


@pytest.mark.parametrize("epoch", [1, 2])
def test_lost_active_epoch_never_looks_like_a_new_one(custody: _Custody, epoch: int) -> None:
    _pending_and_committed(custody)
    if epoch == 2:
        custody.propose_next_epoch()
        custody.custodian._registry()
    _remove_epoch(custody, epoch)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.open()


def test_a_floor_of_an_older_version_learns_its_open_epoch(custody: _Custody) -> None:
    _pending_and_committed(custody)
    custody.custodian.close()
    path = custody.root / "anchors/registry-floor.json"
    floor = json.loads(path.read_bytes())
    assert floor["authorities"][0].pop("openedEpoch") == 1
    path.write_bytes(rfc8785.dumps(floor))
    custody.custodian = custody.open()
    assert json.loads(path.read_bytes())["authorities"][0]["openedEpoch"] == 1
    _remove_epoch(custody, 1)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.open()


@pytest.mark.parametrize("boundary", [1, 2])
def test_a_durable_boundary_without_its_anchor_is_finished(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch, boundary: int
) -> None:
    (first, pending), _ = _pending_and_committed(custody)
    custody.propose_next_epoch()
    atomic, calls = JournalCustodian._atomic, 0

    def interrupt(self: JournalCustodian, directory: int, name: str, *args: Any, **kw: Any) -> None:
        nonlocal calls
        calls += name.endswith(".anchor.json")
        if calls == boundary and name.endswith(".anchor.json"):
            raise OSError
        atomic(self, directory, name, *args, **kw)

    with monkeypatch.context() as patch:
        patch.setattr(JournalCustodian, "_atomic", interrupt)
        with pytest.raises(OSError):
            custody.custodian._registry()
    custody.restart()
    phases = [record.phase for record in custody.records()]
    assert phases[-2:] == ["epoch_seal", "epoch_open"] and phases.count("epoch_seal") == 1
    assert custody.reserve(first[0]) == pending
    custody.restart()


def test_a_checkpoint_after_the_proposal_refuses_it(custody: _Custody) -> None:
    (first, pending), _ = _pending_and_committed(custody)
    custody.propose_next_epoch()
    custody.registration["abortedIntents"] = [pending.recordHash]
    proposed = json.loads(json.dumps(custody.registry))
    old = json.loads(json.dumps(proposed))
    old["registryRevision"] -= 1
    for name in ("firstEpoch", "baseline", "abortedIntents", "closingCheckpointRevision"):
        del old["authorities"][0][name]
    old["authorities"][0]["activeEpoch"] = 1
    custody.registry = old
    custody.save()
    # A release takes this checkpoint. The agent can then use its old reservation again.
    custody.call("checkpoint", role="reader", challenge="f" * 64)
    assert custody.reserve(first[0]) == pending
    custody.registry = proposed
    custody.save()
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.custodian._registry()
    # The refused proposal changed nothing, so the operator can put the old registry back.
    custody.registry = old
    custody.save()
    assert custody.commit(pending, first[1]).phase == "commit"


def test_a_full_older_storage_still_starts(custody: _Custody) -> None:
    _pending_and_committed(custody)
    custody.reserve(custody.fence(2)[0])
    custody.custodian.close()
    path = custody.root / "anchors/registry-floor.json"
    floor = json.loads(path.read_bytes())
    del floor["authorities"][0]["openedEpoch"]
    path.write_bytes(rfc8785.dumps(floor))
    used = sum(
        item.stat().st_size
        for name in ("segments", "anchors")
        for item in (custody.root / name).iterdir()
    )
    # Each open intent keeps its terminal reserve. There is no byte for the new field.
    custody.total = used + 2 * TERMINAL_RESERVE + CHECKPOINT_RESERVE
    custody.custodian = custody.open()
    assert "openedEpoch" not in json.loads(path.read_bytes())["authorities"][0]
    custody.total += 64
    custody.restart()
    assert json.loads(path.read_bytes())["authorities"][0]["openedEpoch"] == 1


@pytest.mark.parametrize("content", [b"", b"{"])
def test_only_an_empty_opening_file_starts_again(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch, content: bytes
) -> None:
    _pending_and_committed(custody)
    custody.propose_next_epoch()
    append = JournalCustodian._append

    def interrupt(self: JournalCustodian, ledger: Any, *args: Any, **kwargs: Any) -> None:
        if ledger.anchor.epoch == 2:
            raise OSError
        append(self, ledger, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(JournalCustodian, "_append", interrupt)
        with pytest.raises(OSError):
            custody.custodian._registry()
    custody.custodian.close()
    custody._write(f"segments/{custody.stream}.2.00000001.jsonl", content)
    if content:
        with pytest.raises(ServiceFault, match="journal_unavailable"):
            custody.open()
        return
    custody.custodian = custody.open()
    assert [record.phase for record in custody.records()][-2:] == ["epoch_seal", "epoch_open"]


def test_an_ordinary_record_without_its_anchor_stays_refused(
    custody: _Custody, monkeypatch: pytest.MonkeyPatch
) -> None:
    _pending_and_committed(custody)
    request, _ = custody.fence(2)

    def interrupt(*args: Any, **kwargs: Any) -> None:
        raise OSError

    with monkeypatch.context() as patch:
        patch.setattr(JournalCustodian, "_atomic", interrupt)
        with pytest.raises(OSError):
            custody.reserve(request)
    custody.custodian.close()
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        custody.open()


def _profile(custody: _Custody, **changes: Any) -> ClientProfile:
    registry = OperatorRegistry.model_validate(custody.registry)
    values: dict[str, Any] = {
        "version": 1,
        "socketPath": "/socket",
        "custodianUid": 1,
        "authorityRef": {"kind": "agent", "id": custody.authority},
        "streamId": custody.stream,
        "epoch": 1,
        "registryRevision": 1,
        "serviceId": custody.service,
        "keyId": "producer-1",
        "signingKeyFile": "/key",
        "recordKeys": [key.model_dump() for key in registry.authorities[0].recordKeys],
        "checkpointKeys": [key.model_dump() for key in registry.authorities[0].checkpointKeys],
        "minimumCheckpointRevision": 0,
        "minimumHeadSequence": 0,
        "minimumHeadHash": ZERO,
    }
    return ClientProfile.model_validate(values | changes)


def test_linked_profile_accepts_only_receipts_inside_the_closed_history(custody: _Custody) -> None:
    (_, pending), (_, _, terminal) = _pending_and_committed(custody)
    plain = _profile(custody)
    # The digest that each enrollment pins stays the same until a rollover.
    assert "firstEpoch" not in plain.model_dump()
    linked = _profile(custody, epoch=2, firstEpoch=1, minimumHeadSequence=terminal.sequence)
    for profile in (plain, linked):
        verify_append_receipt(profile, terminal)
    for profile in (
        _profile(custody, epoch=2),
        _profile(custody, epoch=3, firstEpoch=2, minimumHeadSequence=terminal.sequence),
        _profile(custody, epoch=2, firstEpoch=1, minimumHeadSequence=pending.sequence),
    ):
        with pytest.raises(ServiceFault, match="journal_identity_mismatch"):
            verify_append_receipt(profile, terminal)
    for changes in ({"epoch": 2, "firstEpoch": 2}, {"epoch": 2, "firstEpoch": 1}):
        with pytest.raises(ValidationError, match="journal_invalid_epoch_link"):
            _profile(custody, **changes)


def test_transaction_identity_is_the_same_after_a_rollover(custody: _Custody) -> None:
    def identity(profile: ClientProfile) -> str:
        return child_change_transaction_id(
            profile.authorityRef,
            profile.streamId,
            profile.identity_epoch,
            profile.serviceId,
            profile.keyId,
            str(UUID(int=1)),
        )

    linked = _profile(custody, epoch=4, firstEpoch=1, minimumHeadSequence=9)
    assert identity(_profile(custody)) == identity(linked)


def _at_epoch(baseline: FencedBaseline, epoch: int) -> FencedBaseline:
    return replace(baseline, manifest=baseline.manifest.model_copy(update={"epoch": epoch}))


@pytest.mark.parametrize(
    ("epoch", "recapture", "code"),
    [
        (2, False, "epoch_already_open"),
        (0, False, "epoch_journal_mismatch"),
    ],
)
def test_a_release_needs_the_present_epoch_of_custody(
    custody: _Custody, epoch: int, recapture: bool, code: str
) -> None:
    custody.register_baseline()
    pinned = custody.registration["baseline"]["fileSha256"]
    baseline = read_fenced_baseline(custody.root / f"baselines/{pinned}.baseline.jsonl")
    checkpoint = custody.call("checkpoint", role="reader", challenge="c" * 64)
    fresh = checkpoint.model_copy(update={"epoch": epoch})
    # The refusal comes before the first database access.
    with pytest.raises(ServiceFault, match=code):
        release_source_fence(cast(Any, None), "agent", baseline, fresh, recapture=recapture)


def test_the_operator_steps_name_one_exact_epoch(custody: _Custody) -> None:
    _pending_and_committed(custody)
    registry = OperatorRegistry.model_validate(custody.registry)
    before = _profile(custody)
    custody.register_baseline()
    pinned = custody.registration["baseline"]["fileSha256"]
    baseline = read_fenced_baseline(custody.root / f"baselines/{pinned}.baseline.jsonl")
    settled = Settlement((), (), checkpoint_revision=custody.closing)
    proposed = propose_rollover(registry, baseline, settled)
    custody.registry = proposed.model_dump()
    custody.save()
    # The custodian accepts the proposal as it is, and the same epoch only once.
    assert custody.call("checkpoint", role="reader", challenge="c" * 64).epoch == 2
    with pytest.raises(ServiceFault, match="epoch_registry_mismatch"):
        propose_rollover(proposed, baseline, settled)
    after = linked_profile(before, baseline, proposed.registryRevision)
    assert (after.epoch, after.identity_epoch) == (2, 1)
    assert (after.serviceId, after.keyId) == (before.serviceId, before.keyId)
    assert after.minimumHeadSequence == baseline.manifest.headSequence
    # A source that missed one rollover takes the epoch after the next baseline.
    behind = linked_profile(before, _at_epoch(baseline, 4), proposed.registryRevision)
    assert (behind.epoch, behind.identity_epoch) == (5, 1)
    for wrong, revision in ((after, 9), (before, before.registryRevision)):
        with pytest.raises(ServiceFault, match="epoch_profile_mismatch"):
            linked_profile(wrong, baseline, revision)


def _covering(custody: _Custody, *scopes: str) -> str:
    custody.propose_next_epoch()
    root = str(custody.registration["baseline"]["manifest"]["stateRoot"])
    custody.registration["coverage"] = {"scopes": list(scopes), "stateRoot": root}
    custody.save()
    return root


def _lose(custody: _Custody, *scopes: str, role: str = "producer") -> CoverageState:
    registry = custody.custodian._registry()
    registration = registry.authorities[0]
    source = next(value for value in registration.sources if value.role == role)
    request = CoverageLostRpcRequest(
        authorityRef=registration.authorityRef,
        streamId=custody.stream,
        epoch=registration.activeEpoch,
        registryRevision=registry.registryRevision,
        serviceId=source.serviceId,
        keyId=source.keyId,
        operation="coverage_lost",
        lostScopes=cast(Any, list(scopes)),
    )
    ledger = custody.custodian._ledgers[custody.stream]
    result = custody.custodian._execute(request, source, ledger)
    assert isinstance(result, CoverageState)
    return result


def test_coverage_lasts_until_the_source_reports_a_gap(custody: _Custody) -> None:
    read = partial(custody.call, "checkpoint", role="reader")
    _pending_and_committed(custody)
    # Without a linked baseline there is no claim, and a report changes nothing.
    before = len(custody.records())
    assert _lose(custody, "fencing").coverageScopes == []
    assert len(custody.records()) == before

    root = _covering(custody, "accounting", "action", "fencing")
    opened = read(challenge="a" * 64)
    assert opened.coverageScopes == ["accounting", "action", "fencing"]
    assert opened.stateRoot == root and opened.unresolvedCount == 1
    with pytest.raises(ServiceFault, match="journal_forbidden"):
        _lose(custody, "action", role="reader")

    # The report names only what it ends. A repeat writes no second record.
    for _ in range(2):
        assert _lose(custody, "action", "child").coverageScopes == ["accounting", "fencing"]
        lost = custody.records()[-1]
        assert (lost.phase, lost.data.scopes, lost.epoch) == ("coverage_lost", ["action"], 2)
    assert len(canonical(custody.custodian._ledgers[custody.stream].entries[-1])) < (
        COVERAGE_LOST_BYTES
    )
    custody.restart()
    custody.reserve(custody.fence(7)[0])
    partly = read(challenge="b" * 64)
    assert (partly.coverageScopes, partly.stateRoot) == (["accounting", "fencing"], root)
    assert _lose(custody, "accounting", "fencing").coverageScopes == []
    # A custodian that stops before its next checkpoint still knows the old one was right.
    custody.restart()
    empty = read(challenge="c" * 64)
    assert (empty.coverageScopes, empty.stateRoot) == ([], None)

    # Only the next baseline can start a new claim.
    second = _covering(custody, "action")
    renewed = read(challenge="d" * 64)
    assert (renewed.epoch, renewed.coverageScopes, renewed.stateRoot) == (3, ["action"], second)


def test_the_readers_compute_the_same_coverage(custody: _Custody) -> None:
    _pending_and_committed(custody)
    root = _covering(custody, "action", "fencing")
    custody.call("checkpoint", role="reader", challenge="a" * 64)
    records = custody.records()
    assert covered_by(records) == (["action", "fencing"], root)
    _lose(custody, "fencing")
    assert covered_by(custody.records()) == (["action"], root)
    # A shorter history cannot show a loss, so the signed head decides.
    assert covered_by(records) == (["action", "fencing"], root)


def test_coverage_needs_the_state_root_of_its_own_baseline(custody: _Custody) -> None:
    _pending_and_committed(custody)
    root = _covering(custody, "fencing")
    valid = json.loads(json.dumps(custody.registry))
    changes: tuple[dict[str, Any], ...] = (
        {"coverage": {"scopes": ["fencing"], "stateRoot": "f" * 64}},
        {"coverage": {"scopes": [], "stateRoot": root}},
        {"coverage": {"scopes": ["fencing", "action"], "stateRoot": root}},
        {"baseline": None},
    )
    for change in changes:
        wrong = json.loads(json.dumps(valid))
        wrong["authorities"][0].update(change)
        with pytest.raises(ValidationError):
            OperatorRegistry.model_validate(wrong)
    checkpoint = custody.call("checkpoint", role="reader", challenge="a" * 64)
    partial_claims: tuple[dict[str, Any], ...] = (
        {"coverageScopes": []},
        {"stateRoot": None},
        {"baselineHash": None},
    )
    for update in partial_claims:
        with pytest.raises(ValidationError):
            JournalCheckpoint.model_validate(checkpoint.model_dump() | update)


def test_a_full_journal_still_accepts_the_end_of_coverage(custody: _Custody) -> None:
    _pending_and_committed(custody)
    _covering(custody, "action", "child", "fencing")
    custody.call("checkpoint", role="reader", challenge="a" * 64)
    ledger = custody.custodian._ledgers[custody.stream]
    present = ledger.held
    # One open intent and three covered scopes keep their places.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(recovery_journal_custodian, "MAX_RECORDS", present + 4)
        with pytest.raises(ServiceFault, match="journal_capacity_exceeded"):
            custody.reserve(custody.fence(8)[0])
        for scope in ("action", "child", "fencing"):
            _lose(custody, scope)
        assert ledger.held == present + 3
