"""Qualify received-artifact ingress against the real migrated schema and a private volume.

The recipient's online original-authority claim and the live task check are
installed dependencies. Production passes ``DisclosureRecipient.claim`` and
``WorkStore.continuation``, which have their own real-service qualification.
Here they are explicit test doubles that can refuse, so every authority
boundary of the ingress path is exercised against real PostgreSQL and files.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import secrets
import shutil
import tempfile
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
import rfc8785
from joserfc.jwk import RSAKey
from sqlalchemy import Connection, Engine, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifact_volume import ArtifactLimits
from mycelial.services.artifacts import ArtifactStore
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.disclosure_broker import DisclosureOffer, InlineDisclosureStream
from mycelial.services.disclosure_offers import DisclosureInbox
from mycelial.services.received_artifacts import ReceivedArtifacts, received_artifact_id
from mycelial.services.retention_files import ArtifactCleanup
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore
from mycelial.services.work import WorkStore
from mycelial.services.work_contracts import WorkContracts
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.workers import WorkerStore
from mycelial.trusted_process import InstalledProcess, StagedInput, TrustedProcess, WorkerNotStarted
from tools.identity_fixture import available_port, create_tls_files
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A19"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECEIVED_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL received-artifact qualification",
    ),
]


def stamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass
class Environment:
    settings: ServiceSettings
    operator: Engine
    pools: DatabasePools
    store: ControlStore


@pytest.fixture(scope="module")
def environment() -> Iterator[Environment]:
    """Start only TLS PostgreSQL; ingress needs no issuer or running service."""
    engine_path = shutil.which("docker")
    assert engine_path is not None
    directory = Path(tempfile.mkdtemp(prefix="mycelial-received-"))
    directory.chmod(0o750)
    fixture = ServiceFixture(
        directory=directory,
        engine=engine_path,
        service_key=RSAKey.generate_key(2048),
        operator_key=RSAKey.generate_key(2048),
        tls=create_tls_files(directory),
        issuer_port=available_port(),
        database_port=available_port(),
        database_password=secrets.token_urlsafe(32),
        issuer_database_password=secrets.token_urlsafe(32),
        replay_password=secrets.token_urlsafe(32),
    )
    operator = pools = None
    try:
        fixture.start_database()
        settings, migrator = fixture.provision("received", owner=uuid4().int, agent=uuid4().int)
        operator = create_pool(migrator, 1, control=False)
        pools = DatabasePools(settings.database, "agent")
        yield Environment(settings, operator, pools, ControlStore(pools, settings))
    finally:
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


@pytest.fixture(autouse=True)
def fresh_disk_telemetry(environment: Environment) -> None:
    """Stand in for the separately privileged node monitor that admission requires."""
    with environment.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.storage_pressure SET observed_at=clock_timestamp(),"
                "used_percent=1 WHERE singleton"
            )
        )


@dataclass
class Claims:
    """Recipient original-authority claims; ``refuse`` models a denied authority."""

    refuse: bool = False
    calls: int = 0

    def claim(self, offer: DisclosureOffer) -> datetime:
        self.calls += 1
        if self.refuse:
            raise ServiceFault("disclosure_unavailable", 403)
        return datetime.now(UTC) + timedelta(minutes=5)


@dataclass
class TaskAuthority:
    """Live task check; flipping ``current`` models cancellation or revoked membership."""

    current: bool = True
    seen: list[UUID] = field(default_factory=list)

    def __call__(self, connection: Connection, task: dict[str, Any]) -> None:
        self.seen.append(task["task_id"])
        if not self.current:
            raise ServiceFault("parent_task_authority_unavailable", 403)


@dataclass
class Case:
    """One accepted task whose inline input names a requester-owned artifact."""

    task: UUID
    requester: UUID
    source: dict[str, str]
    data: bytes
    complete_by: datetime
    retention: dict[str, Any]
    context: dict[str, Any]


def accepted_task(
    e: Environment,
    data: bytes,
    *,
    complete_by: datetime | None = None,
    lifecycle: str = "open",
    named: bool = True,
) -> Case:
    task, requester, request, operation = uuid4(), uuid4(), uuid4(), uuid4()
    complete_by = complete_by or datetime.now(UTC) + timedelta(minutes=10)
    digest = hashlib.sha256(data).hexdigest()
    source = {"ownerAgentId": str(requester), "artifactId": str(uuid4()), "sha256": digest}
    root = {"agentId": str(requester), "goalId": str(uuid4())}
    task_ref = {"agentId": e.settings.instance_id, "taskId": str(task)}
    context = {
        "kind": "task",
        "taskRef": task_ref,
        "rootGoalRef": root,
        "requestId": str(request),
        "operationId": str(operation),
        "completeBy": stamp(complete_by),
    }
    record: dict[str, Any] = {
        "taskRef": task_ref,
        "requesterAgentId": str(requester),
        "lifecycle": lifecycle,
        "acceptedTerms": {
            "rootGoalRef": root,
            "requestId": str(request),
            "operationId": str(operation),
            "completeBy": stamp(complete_by),
        },
    }
    task_input = {
        "artifactRef": {**source, "mediaType": "text/csv"}
        if named
        else {**source, "artifactId": str(uuid4()), "mediaType": "text/csv"}
    }
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.work_tasks(task_id,requester_id,request_id,"
                "input_received,record) VALUES (:task,:requester,:request,true,"
                "CAST(:record AS jsonb))"
            ),
            {
                "task": task,
                "requester": requester,
                "request": request,
                "record": rfc8785.dumps(record).decode(),
            },
        )
        connection.execute(
            text("INSERT INTO payload.work_tasks VALUES (:task,'{}',CAST(:input AS jsonb),'{}')"),
            {"task": task, "input": rfc8785.dumps(task_input).decode()},
        )
    origin = {
        "authorityAgentId": str(requester),
        "artifactId": source["artifactId"],
        "sha256": digest,
        "originalOwnerId": str(uuid4()),
    }
    retention = {
        "originalOwnerId": origin["originalOwnerId"],
        "collectedAt": stamp(datetime.now(UTC)),
        "deleteBy": stamp(datetime.now(UTC) + timedelta(hours=1)),
        "classification": "internal",
        "sourceRefs": [],
        "sourceDeleteBy": [],
        "originRefs": [origin],
        "policyRef": {"name": "requester-policy", "version": "1", "sha256": "c" * 64},
    }
    return Case(task, requester, source, data, complete_by, retention, context)


def offer(e: Environment, case: Case, **changes: Any) -> DisclosureOffer:
    binding = {
        "actionId": str(uuid4()),
        "transferId": str(uuid4()),
        "senderAgentId": str(case.requester),
        "recipientAgentId": e.settings.instance_id,
        "context": case.context,
        "dataSha256": case.source["sha256"],
        "purpose": "work",
        "deleteBy": case.retention["deleteBy"],
        "completeBy": stamp(datetime.now(UTC) + timedelta(minutes=5)),
        "originRefs": case.retention["originRefs"],
    }
    binding.update(changes)
    decisions = [
        {"originRef": origin, "disclosureId": str(uuid4()), "requestSha256": "0" * 64}
        for origin in binding["originRefs"]
    ]
    return DisclosureOffer(rfc8785.dumps(binding), rfc8785.dumps(decisions))


def stream(
    case: Case, data: bytes | None = None, guard: Callable[[], None] = lambda: None
) -> InlineDisclosureStream:
    return InlineDisclosureStream(case.data if data is None else data, case.retention, guard)


def volume(tmp_path: Path) -> Path:
    root = tmp_path / "volume"
    root.mkdir(mode=0o700)
    return root


def reserved(e: Environment) -> int:
    with e.operator.begin() as connection:
        return int(
            connection.execute(
                text("SELECT coalesce(sum(reserved_bytes),0) FROM control.artifacts")
            ).scalar_one()
        )


def row_state(e: Environment, artifact: UUID) -> str | None:
    with e.operator.begin() as connection:
        state = connection.execute(
            text("SELECT state FROM control.artifacts WHERE artifact_id=:id"), {"id": artifact}
        ).scalar_one_or_none()
    return None if state is None else str(state)


def read_all(received: ReceivedArtifacts, case: Case) -> bytes:
    with received.open_for_task(case.task, case.source, lambda: None) as reader:
        chunks = []
        while chunk := reader.read():
            chunks.append(chunk)
    return b"".join(chunks)


def test_commits_verified_bytes_as_task_bound_input_with_durable_receipt(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"record_id,value\nr0,1\n" * 4000)  # spans several chunks
    claims, authority = Claims(), TaskAuthority()
    received = ReceivedArtifacts(ArtifactStore(e.store, root), claims, authority)
    before = reserved(e)
    receipt = received.receive(offer(e, case), stream(case))

    artifact = received_artifact_id(e.settings.instance_id, case.task, case.source)
    assert receipt["state"] == "committed"
    assert receipt["artifactRef"]["artifactId"] == str(artifact)
    assert receipt["sourceRef"] == case.source
    assert receipt["taskRef"] == case.context["taskRef"]
    assert receipt["sizeBytes"] == len(case.data)
    # Lifetime: the task deadline, not the longer original retention.
    assert datetime.fromisoformat(receipt["deleteBy"]) == case.complete_by
    assert claims.calls == 2 and case.task in authority.seen
    # Quota settles to the actual size, not the reserved 64 MiB bound.
    assert reserved(e) - before == len(case.data)
    assert read_all(received, case) == case.data


def test_retried_delivery_is_idempotent_and_restart_keeps_the_object(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"abc")
    claims = Claims()
    first = ReceivedArtifacts(ArtifactStore(e.store, root), claims, TaskAuthority())
    receipt = first.receive(offer(e, case), stream(case))
    first.artifacts.close()

    restarted = ReceivedArtifacts(ArtifactStore(e.store, root), claims, TaskAuthority())
    retry = stream(case)
    # A retried transfer of the same source identity returns the same receipt
    # without claiming again or consuming any byte.
    assert restarted.receive(offer(e, case), retry) == receipt
    assert retry.position == 0 and claims.calls == 2
    assert read_all(restarted, case) == b"abc"


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"recipientAgentId": str(uuid4())}, "task_context_required"),
        ({"senderAgentId": str(uuid4())}, "received_input_unbound"),
        ({"dataSha256": "d" * 64}, "received_input_unbound"),
        ({"originRefs": "other"}, "received_input_unbound"),
        ({"context": "goal"}, "task_context_required"),
        ({"context": "deadline"}, "received_input_unbound"),
    ],
)
def test_offers_not_bound_to_the_accepted_task_input_commit_nothing(
    environment: Environment, tmp_path: Path, change: dict[str, Any], code: str
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"abc")
    if change.get("originRefs") == "other":
        change = {"originRefs": [{**case.retention["originRefs"][0], "artifactId": str(uuid4())}]}
    elif change.get("context") == "goal":
        change = {"context": {"kind": "goal", "goalRef": case.context["rootGoalRef"]}}
    elif change.get("context") == "deadline":
        later = stamp(case.complete_by + timedelta(hours=1))
        change = {"context": {**case.context, "completeBy": later}}
    claims = Claims()
    received = ReceivedArtifacts(ArtifactStore(e.store, root), claims, TaskAuthority())
    before, source = reserved(e), stream(case)
    with pytest.raises(ServiceFault) as refused:
        received.receive(offer(e, case, **change), source)
    assert refused.value.code == code
    assert source.position == 0 and claims.calls == 0 and reserved(e) == before
    assert (
        row_state(e, received_artifact_id(e.settings.instance_id, case.task, case.source)) is None
    )


@pytest.mark.parametrize(
    "setup", ["closed_task", "unnamed_input", "revoked_task", "refused_original"]
)
def test_missing_local_or_original_authority_commits_nothing(
    environment: Environment, tmp_path: Path, setup: str
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(
        e,
        b"abc",
        lifecycle="completed" if setup == "closed_task" else "open",
        named=setup != "unnamed_input",
    )
    claims = Claims(refuse=setup == "refused_original")
    authority = TaskAuthority(current=setup != "revoked_task")
    received = ReceivedArtifacts(ArtifactStore(e.store, root), claims, authority)
    before, source = reserved(e), stream(case)
    with pytest.raises(ServiceFault):
        received.receive(offer(e, case), source)
    assert source.position == 0 and reserved(e) == before
    assert (
        row_state(e, received_artifact_id(e.settings.instance_id, case.task, case.source)) is None
    )


@pytest.mark.parametrize("fault", ["changed_bytes", "oversize", "truncated"])
def test_unverified_streams_leave_no_readable_object_and_release_quota(
    environment: Environment, tmp_path: Path, fault: str
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"exact bytes" * 10000)
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    before = reserved(e)
    data = {"changed_bytes": b"other bytes" * 10000, "truncated": case.data[:-1]}.get(fault)
    with pytest.raises(ServiceFault) as refused:
        received.receive(
            offer(e, case),
            stream(case, data),
            max_bytes=1024 if fault == "oversize" else None,
        )
    assert refused.value.code == (
        "payload_too_large" if fault == "oversize" else "artifact_digest_mismatch"
    )
    artifact = received_artifact_id(e.settings.instance_id, case.task, case.source)
    assert row_state(e, artifact) == "failed" and reserved(e) == before
    assert not list(root.glob("*"))
    with pytest.raises(ServiceFault):
        read_all(received, case)
    # The failed identity can be delivered again correctly.
    assert received.receive(offer(e, case), stream(case))["sizeBytes"] == len(case.data)


def test_task_revoked_during_transfer_gets_no_input(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"x" * 200000)
    authority = TaskAuthority()
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), authority)
    before = reserved(e)
    reads = 0

    def revoke_after_first_chunk() -> None:
        nonlocal reads
        reads += 1
        if reads == 2:
            authority.current = False

    with pytest.raises(ServiceFault):
        received.receive(offer(e, case), stream(case, guard=revoke_after_first_chunk))
    artifact = received_artifact_id(e.settings.instance_id, case.task, case.source)
    assert row_state(e, artifact) == "failed" and reserved(e) == before
    authority.current = True
    with pytest.raises(ServiceFault):
        read_all(received, case)


def test_only_the_bound_task_can_read_and_reads_recheck_authority(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case, other = accepted_task(e, b"abc"), accepted_task(e, b"abc")
    authority = TaskAuthority()
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), authority)
    receipt = received.receive(offer(e, case), stream(case))
    artifact = UUID(receipt["artifactRef"]["artifactId"])
    with pytest.raises(ServiceFault):
        received.open_for_task(other.task, case.source, lambda: None)
    with pytest.raises(ServiceFault):
        received.open_for_task(case.task, {**case.source, "artifactId": str(uuid4())}, lambda: None)
    # A received copy never carries onward-disclosure consent.
    with e.operator.begin() as connection:
        consent = connection.execute(
            text(
                "SELECT control_retention_allowed FROM control.origin_contents "
                "WHERE artifact_id=:id"
            ),
            {"id": artifact},
        ).scalar_one()
    assert consent is False
    with received.open_for_task(case.task, case.source, lambda: None) as reader:
        assert reader.read(1) == b"a"
        authority.current = False
        with pytest.raises(ServiceFault):
            reader.read(1)


def test_concurrent_delivery_of_the_same_identity_is_busy(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"y" * 200000)
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    outcomes: list[str] = []

    calls = 0

    def overlapping_delivery() -> None:
        nonlocal calls
        calls += 1  # call 1 reads retention; call 2 precedes the first byte
        if calls == 2:
            outcomes.append("started")
            with pytest.raises(ServiceFault) as busy:
                received.receive(offer(e, case), stream(case))
            outcomes.append(busy.value.code)

    receipt = received.receive(offer(e, case), stream(case, guard=overlapping_delivery))
    assert outcomes == ["started", "artifact_busy"]
    assert receipt["sizeBytes"] == 200000


def test_expiry_at_task_deadline_denies_reads_and_cleanup_removes_the_file(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"short lived", complete_by=datetime.now(UTC) + timedelta(seconds=4))
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    receipt = received.receive(offer(e, case), stream(case))
    artifact = UUID(receipt["artifactRef"]["artifactId"])
    cleanup = ArtifactCleanup(e.store, root)
    try:
        with e.pools.ordinary.begin() as connection:
            assert not cleanup.clean(connection, artifact).removed
        time.sleep(max(0.0, (case.complete_by - datetime.now(UTC)).total_seconds()) + 0.5)
        with pytest.raises(ServiceFault):
            read_all(received, case)
        with e.pools.ordinary.begin() as connection:
            result = cleanup.clean(connection, artifact)
        assert result.removed and result.reason_code == "durable_local_removal"
        assert not list(root.glob("*.blob"))
    finally:
        cleanup.close()


def test_recovery_journal_profile_fails_closed(environment: Environment, tmp_path: Path) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"abc")
    settings = e.settings.model_copy(update={"recovery_journal_profile": str(tmp_path / "j")})
    store = ControlStore(e.pools, settings)
    received = ReceivedArtifacts(ArtifactStore(store, root), Claims(), TaskAuthority())
    # The named profile does not exist. Receiving must not go on without capture.
    with pytest.raises(ServiceFault, match="unsafe_configuration_file"):
        received.receive(offer(e, case), stream(case))
    assert not list(root.glob("*.blob"))


def owner_identity(e: Environment) -> AuthenticatedIdentity:
    """The provisioned owner principal, granted artifact management for these checks."""
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:artifact:manage') WHERE principal_id=:id AND NOT "
                "('owner:artifact:manage'=ANY(scopes))"
            ),
            {"id": UUID(int=301)},
        )
    return AuthenticatedIdentity(
        UUID(int=301), UUID(e.settings.instance_id), "explicit-harness", "fresh"
    )


def test_owner_artifact_reads_refuse_received_objects(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    owner = owner_identity(e)
    case = accepted_task(e, b"abc")
    artifacts = ArtifactStore(e.store, root)
    received = ReceivedArtifacts(artifacts, Claims(), TaskAuthority())
    artifact = UUID(received.receive(offer(e, case), stream(case))["artifactRef"]["artifactId"])
    for read in (artifacts.manifest, artifacts.open):
        with pytest.raises(ServiceFault) as refused:
            read(owner, artifact)
        assert refused.value.code == "not_found"
    # The bound task can still read it through its own reader.
    assert read_all(received, case) == b"abc"


def test_sender_retention_is_read_before_the_storage_lock(
    environment: Environment, tmp_path: Path
) -> None:
    """A sender guard doing slow online checks must not hold the shared storage lock."""
    e, root = environment, volume(tmp_path)
    case, other = accepted_task(e, b"abc"), accepted_task(e, b"def")
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    nested: list[dict[str, Any]] = []

    def deliver_other_during_retention_check() -> None:
        if not nested:
            nested.append(received.receive(offer(e, other), stream(other)))

    received.receive(offer(e, case), stream(case, guard=deliver_other_during_retention_check))
    assert nested and nested[0]["sizeBytes"] == 3


def payload_manifest(e: Environment, artifact: UUID) -> dict[str, Any]:
    with e.operator.begin() as connection:
        manifest: dict[str, Any] = connection.execute(
            text("SELECT manifest FROM payload.artifacts WHERE artifact_id=:id"),
            {"id": artifact},
        ).scalar_one()
    return manifest


def test_crash_mid_transfer_retains_the_reservation_until_reconciled(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"z" * 200000)
    artifacts = ArtifactStore(e.store, root, limits=ArtifactLimits(total_seconds=2))
    received = ReceivedArtifacts(artifacts, Claims(), TaskAuthority())
    before = reserved(e)
    reads = 0

    def crash_after_first_chunk() -> None:
        nonlocal reads
        reads += 1
        if reads == 3:  # retention read, first chunk, then the process "dies"
            raise SystemExit("simulated crash")

    # A crashed process never runs its cleanup; model that by skipping _finish.
    artifacts._finish = lambda row, slot: None  # type: ignore[method-assign]
    with pytest.raises(SystemExit):
        received.receive(offer(e, case), stream(case, guard=crash_after_first_chunk))
    artifact = received_artifact_id(e.settings.instance_id, case.task, case.source)
    assert row_state(e, artifact) == "receiving" and reserved(e) > before
    with pytest.raises(ServiceFault):
        read_all(received, case)

    restarted = ReceivedArtifacts(
        ArtifactStore(e.store, root, limits=ArtifactLimits(total_seconds=2)),
        Claims(),
        TaskAuthority(),
    )
    with pytest.raises(ServiceFault, match="artifact_busy"):
        restarted.receive(offer(e, case), stream(case))
    time.sleep(2.2)  # past the fixed transfer deadline
    assert restarted.artifacts.reconcile(owner_identity(e)) >= 1
    assert row_state(e, artifact) == "failed" and reserved(e) == before
    assert not list(root.glob("*"))
    assert restarted.receive(offer(e, case), stream(case))["sizeBytes"] == 200000


def test_retry_after_failure_keeps_the_first_collection_clock(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"abc")
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    with pytest.raises(ServiceFault):
        received.receive(offer(e, case), stream(case, b"abd"))
    artifact = received_artifact_id(e.settings.instance_id, case.task, case.source)
    first = payload_manifest(e, artifact)["retention"]["collectedAt"]
    time.sleep(1.1)
    received.receive(offer(e, case), stream(case))
    assert payload_manifest(e, artifact)["retention"]["collectedAt"] == first


def test_original_retention_shorter_than_the_task_deadline_wins(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"abc", complete_by=datetime.now(UTC) + timedelta(hours=2))
    original = datetime.now(UTC).replace(microsecond=0) + timedelta(minutes=30)
    case.retention["deleteBy"] = stamp(original)
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    receipt = received.receive(offer(e, case), stream(case))
    assert datetime.fromisoformat(receipt["deleteBy"]) == original


def test_transfer_slots_bound_concurrent_receives_and_are_released(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    first, second = accepted_task(e, b"a" * 200000), accepted_task(e, b"b")
    artifacts = ArtifactStore(e.store, root, limits=ArtifactLimits(concurrent=1))
    received = ReceivedArtifacts(artifacts, Claims(), TaskAuthority())
    outcomes: list[str] = []
    calls = 0

    def second_delivery_while_slot_held() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            with pytest.raises(ServiceFault) as full:
                received.receive(offer(e, second), stream(second))
            outcomes.append(full.value.code)

    received.receive(offer(e, first), stream(first, guard=second_delivery_while_slot_held))
    assert outcomes == ["artifact_capacity"]
    assert received.receive(offer(e, second), stream(second))["sizeBytes"] == 1


def test_cancellation_committed_mid_transfer_gets_no_input(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"c" * 200000)
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    before, calls = reserved(e), 0

    def cancel_task() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            with e.operator.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE control.work_tasks SET record=jsonb_set(record,'{lifecycle}',"
                        "'\"cancelled\"') WHERE task_id=:task"
                    ),
                    {"task": case.task},
                )

    with pytest.raises(ServiceFault, match="received_input_unbound"):
        received.receive(offer(e, case), stream(case, guard=cancel_task))
    artifact = received_artifact_id(e.settings.instance_id, case.task, case.source)
    assert row_state(e, artifact) == "failed" and reserved(e) == before


# -- ticket 55: staging received input for trusted-process workers -------------

STAGED_READER = """
import hashlib
from mycelial.worker_channel import JobChannel
channel = JobChannel.connect()
with channel.artifact(channel.input["artifactRef"]) as stream:
    data = stream.read()
channel.result({"sha256": hashlib.sha256(data).hexdigest(), "sizeBytes": len(data)})
"""


def handler(tmp_path: Path, source: str = STAGED_READER) -> InstalledProcess:
    script = tmp_path / f"{uuid4().hex}.py"
    script.write_text(source)
    script.chmod(0o600)
    return InstalledProcess(script, hashlib.sha256(script.read_bytes()).hexdigest())


def worker_job() -> dict[str, Any]:
    return {
        "jobId": str(uuid4()),
        "generation": 1,
        "completeBy": stamp(datetime.now(UTC) + timedelta(seconds=60)),
    }


def task_row(e: Environment, task: UUID) -> dict[str, Any]:
    with e.operator.begin() as connection:
        found = (
            connection.execute(
                text(
                    "SELECT t.*,p.input FROM control.work_tasks t LEFT JOIN payload.work_tasks p "
                    "USING(task_id) WHERE task_id=:task"
                ),
                {"task": task},
            )
            .mappings()
            .one()
        )
    return dict(found)


def staged_inputs(e: Environment, received: ReceivedArtifacts, case: Case) -> list[StagedInput]:
    task = task_row(e, case.task)
    with e.pools.ordinary.begin() as connection:
        items = [
            received.bound_input(connection, task, source) for source in received.task_sources(task)
        ]

    def opener(source: dict[str, Any]) -> Callable[[], Any]:
        return lambda: received.open_for_task(case.task, source, lambda: None)

    return [
        StagedInput(item.reference, item.source, item.size, opener(item.source)) for item in items
    ]


def test_received_input_is_staged_and_read_by_a_real_worker(
    environment: Environment, tmp_path: Path
) -> None:
    e, root, staging = environment, volume(tmp_path), tmp_path / "staging"
    staging.mkdir(mode=0o700)
    case = accepted_task(e, b"record_id,value\n" + b"r,1\n" * 40000)
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    received.receive(offer(e, case), stream(case))
    inputs = staged_inputs(e, received, case)
    assert [item.source for item in inputs] == [case.source]
    outcome = TrustedProcess(staging).run(
        handler(tmp_path), worker_job(), {"artifactRef": case.source}, inputs=inputs
    )
    assert outcome.execution == "completed", outcome
    assert outcome.output == {
        "sha256": case.source["sha256"],
        "sizeBytes": len(case.data),
    }
    assert list(staging.iterdir()) == []


def test_undelivered_or_foreign_inputs_do_not_resolve(
    environment: Environment, tmp_path: Path
) -> None:
    e, root = environment, volume(tmp_path)
    case, other = accepted_task(e, b"abc"), accepted_task(e, b"abc")
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    with e.pools.ordinary.begin() as connection, pytest.raises(ServiceFault) as missing:
        received.bound_input(connection, task_row(e, case.task), case.source)
    assert missing.value.code == "received_input_missing"
    received.receive(offer(e, case), stream(case))
    # Another task naming the same source cannot reach this task's object.
    with e.pools.ordinary.begin() as connection, pytest.raises(ServiceFault) as foreign:
        received.bound_input(connection, task_row(e, other.task), case.source)
    assert foreign.value.code == "received_input_missing"


def test_expired_received_input_cannot_be_staged(environment: Environment, tmp_path: Path) -> None:
    e, root = environment, volume(tmp_path)
    case = accepted_task(e, b"abc", complete_by=datetime.now(UTC) + timedelta(seconds=3))
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    received.receive(offer(e, case), stream(case))
    time.sleep(max(0.0, (case.complete_by - datetime.now(UTC)).total_seconds()) + 0.5)
    with e.pools.ordinary.begin() as connection, pytest.raises(ServiceFault) as expired:
        received.bound_input(connection, task_row(e, case.task), case.source)
    assert expired.value.code == "content_expired"


def test_authority_revoked_during_copy_never_starts_the_worker(
    environment: Environment, tmp_path: Path
) -> None:
    e, root, staging = environment, volume(tmp_path), tmp_path / "staging"
    staging.mkdir(mode=0o700)
    case = accepted_task(e, b"q" * 300000)
    authority = TaskAuthority()
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), authority)
    received.receive(offer(e, case), stream(case))
    inputs = staged_inputs(e, received, case)
    marker = tmp_path / "started"
    reads = 0
    original = inputs[0].open

    def revoking_open() -> Any:
        reader = original()
        real_read = reader.read

        def read(size: int | None = None) -> bytes:
            nonlocal reads
            reads += 1
            if reads == 2:
                authority.current = False
            return real_read(size)

        reader.read = read  # type: ignore[method-assign]
        return reader

    inputs[0] = StagedInput(inputs[0].reference, inputs[0].source, inputs[0].size, revoking_open)
    with pytest.raises(WorkerNotStarted):
        TrustedProcess(staging).run(
            handler(tmp_path, f"open({str(marker)!r}, 'w').close()\n"),
            worker_job(),
            {},
            inputs=inputs,
        )
    assert not marker.exists() and list(staging.iterdir()) == []


def worker_store(e: Environment, root: Path, staging: Path) -> WorkerStore:
    """A real WorkerStore over the migrated schema; the coordinator fence is a stub."""
    work = WorkStore(
        e.store,
        WorkContracts(e.settings.instance_id, None),
        DisclosureInbox(e.store, {}, None),
        cast(Any, None),  # peer clients are unused by these paths
        None,
        fence=lambda connection, generation: 1,
    )
    return WorkerStore(
        work,
        WorkerCatalog(None),
        received=ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority()),
        staging_root=staging,
    )


def test_job_input_bound_applies_to_the_total_of_all_inputs(
    environment: Environment, tmp_path: Path
) -> None:
    e, root, staging = environment, volume(tmp_path), tmp_path / "staging"
    staging.mkdir(mode=0o700)
    first = accepted_task(e, b"a" * 600)
    second_data = b"b" * 600
    digest = hashlib.sha256(second_data).hexdigest()
    second_source = {**first.source, "artifactId": str(uuid4()), "sha256": digest}
    second_origin = {
        **first.retention["originRefs"][0],
        "artifactId": second_source["artifactId"],
        "sha256": digest,
    }
    second = replace(
        first,
        source=second_source,
        data=second_data,
        retention={**first.retention, "originRefs": [second_origin]},
    )
    with e.operator.begin() as connection:
        connection.execute(
            text("UPDATE payload.work_tasks SET input=CAST(:input AS jsonb) WHERE task_id=:task"),
            {
                "task": first.task,
                "input": rfc8785.dumps(
                    {"artifactRef": first.source, "second": {"artifactRef": second_source}}
                ).decode(),
            },
        )
    workers = worker_store(e, root, staging)
    try:
        assert workers.received is not None
        workers.received.receive(offer(e, first), stream(first))
        workers.received.receive(offer(e, second), stream(second))
        task = task_row(e, first.task)

        def request(limit: int) -> dict[str, Any]:
            return {"message": {"payload": {"constraints": {"maxInputBytes": limit}}}}

        with e.pools.ordinary.begin() as connection:
            assert len(workers._received_inputs(connection, task, request(1200))) == 2
            # Each file fits on its own; together they exceed the job bound.
            with pytest.raises(ServiceFault, match="artifact_input_too_large"):
                workers._received_inputs(connection, task, request(1000))
    finally:
        workers.executor.shutdown(wait=False)


def test_reconciliation_removes_staging_left_by_a_lost_runtime(
    environment: Environment, tmp_path: Path
) -> None:
    e, root, staging = environment, volume(tmp_path), tmp_path / "staging"
    staging.mkdir(mode=0o700)
    workers = worker_store(e, root, staging)
    try:
        live, stale, in_use = uuid4(), uuid4(), uuid4()
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.worker_jobs(job_id,task_id,holder,"
                    "coordinator_generation,session_sha256,session_active,job,session,"
                    "result_id,delete_by) VALUES (:job,:task,:holder,1,:sha,true,'{}','{}',"
                    ":result,:delete)"
                ),
                {
                    "job": live,
                    "task": uuid4(),
                    "holder": workers.holder,
                    "sha": "c" * 64,
                    "result": uuid4(),
                    "delete": datetime.now(UTC) + timedelta(hours=1),
                },
            )
        for job_id in (live, stale, in_use):
            (staging / str(job_id) / "artifacts").mkdir(parents=True)
            sealed = staging / str(job_id) / "artifacts" / "input"
            sealed.write_bytes(b"left behind")
            sealed.chmod(0o400)
            (staging / str(job_id) / "artifacts").chmod(0o500)
        outside = tmp_path / "outside"
        outside.write_bytes(b"not staging")
        (staging / str(uuid4())).symlink_to(outside)
        stray_file = staging / str(uuid4())
        stray_file.write_bytes(b"operator file")
        (staging / "operator-notes").mkdir()

        # A job this process is still running survives even with no live session row.
        with workers._running_root(str(in_use)):
            workers.interrupted()

        assert sorted(path.name for path in staging.iterdir()) == sorted(
            [str(live), str(in_use), stray_file.name, "operator-notes"]
        )
        assert outside.read_bytes() == b"not staging"
    finally:
        workers.executor.shutdown(wait=False)
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.worker_jobs SET session_active=false WHERE job_id=:id"),
                {"id": live},
            )
    # A missing staging root does not break reconciliation.
    missing = worker_store(e, root, tmp_path / "absent")
    try:
        missing.interrupted()
    finally:
        missing.executor.shutdown(wait=False)


@pytest.mark.parametrize("name", ["profile.csv", "checksum.bytes"])
def test_installed_reference_handler_reads_its_received_artifact(
    environment: Environment, tmp_path: Path, name: str
) -> None:
    """Ticket 33: each catalog-installed reference handler runs on genuine received input."""
    from examples.reference_apps.catalog import write_catalog
    from examples.reference_apps.contracts import load_reference_contracts

    e, root, staging = environment, volume(tmp_path), tmp_path / "staging"
    staging.mkdir(mode=0o700)
    fixtures = json.loads(
        (
            Path(__file__).resolve().parents[2] / "docs/contracts/v1/reference-applications.json"
        ).read_text()
    )
    dataset = Path(__file__).resolve().parents[2] / "docs/contracts/v1/reference-dataset.csv"
    data, expected = (
        (dataset.read_bytes(), fixtures["csvFixture"]["expected"])
        if name == "profile.csv"
        else (b"abc", fixtures["checksumFixtures"][1]["expected"])
    )
    case = accepted_task(e, data)
    received = ReceivedArtifacts(ArtifactStore(e.store, root), Claims(), TaskAuthority())
    received.receive(offer(e, case), stream(case))
    catalog = WorkerCatalog(str(write_catalog(tmp_path / "handlers")))
    contract = dict(load_reference_contracts()[name]["contractRef"])
    installed = catalog.select(contract).process
    assert isinstance(installed, InstalledProcess)
    outcome = TrustedProcess(staging).run(
        installed,
        worker_job(),
        {"artifactRef": {**case.source, "mediaType": "text/csv"}},
        inputs=staged_inputs(e, received, case),
        constraints={"maxInputBytes": len(data)},
    )
    assert outcome.execution == "completed", outcome
    assert outcome.output == expected
    assert list(staging.iterdir()) == []


def test_declared_source_identity_distinguishes_equal_content_artifacts(
    environment: Environment, tmp_path: Path
) -> None:
    e = environment
    case = accepted_task(e, b"same bytes, distinct artifact identities")
    other = {**case.source, "artifactId": str(uuid4())}
    original = case.retention["originRefs"][0]
    case.retention["originRefs"].append({**original, "artifactId": other["artifactId"]})
    with e.operator.begin() as connection:
        connection.execute(
            text("UPDATE payload.work_tasks SET input=CAST(:input AS jsonb) WHERE task_id=:task"),
            {
                "task": case.task,
                "input": rfc8785.dumps({"first": case.source, "second": other}).decode(),
            },
        )
    received = ReceivedArtifacts(
        ArtifactStore(e.store, volume(tmp_path)), Claims(), TaskAuthority()
    )
    try:
        for source in (case.source, other):
            receipt = received.receive(
                offer(e, case),
                stream(case),
                max_bytes=len(case.data),
                source_artifact=UUID(source["artifactId"]),
            )
            assert receipt["sourceRef"] == source
            with received.open_for_task(case.task, source, lambda: None) as value:
                assert value.read() == case.data
    finally:
        received.artifacts.close()
