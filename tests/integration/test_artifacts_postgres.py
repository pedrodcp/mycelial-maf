"""Qualify private artifact files and exact-action disclosure against real services."""

from __future__ import annotations

import argparse
import hashlib
import io
import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.artifact_cli import execute
from mycelial.services.artifacts import ArtifactLimits, ArtifactStore
from mycelial.services.origins import OriginStore
from mycelial.services.settings import ServiceFault
from tests.integration.test_disclosure_broker_postgres import broker
from tests.integration.test_disclosure_postgres import (
    DisclosureEnvironment,
    activate_sharing,
)
from tests.integration.test_disclosure_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_goals_postgres import allocation_case as _allocation_case
from tests.integration.test_live_authority import environment as _authority_environment
from tests.integration.test_policy_postgres import Environment, activate, policy
from tests.integration.test_policy_postgres import environment as _policy_environment

policy_environment = _policy_environment
disclosure_environment = _disclosure_environment
allocation_case = _allocation_case
authority_environment = _authority_environment

pytestmark = [
    pytest.mark.acceptance("A19", "A72", "A73", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_ARTIFACT_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit PostgreSQL/Keycloak private-volume compatibility qualification",
    ),
]


@pytest.fixture(scope="module")
def prepared(policy_environment: Environment) -> Environment:
    e = policy_environment
    activate(e, policy(e))
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:artifact:manage') WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    return e


def store(e: Environment, root: Path, **bounds: int) -> ArtifactStore:
    root.mkdir(mode=0o700)
    return ArtifactStore(e.store.store, root, limits=ArtifactLimits(**bounds))


def put(
    e: Environment,
    artifacts: ArtifactStore,
    data: bytes = b"retained opaque bytes",
    *,
    artifact: UUID | None = None,
    **overrides: Any,
) -> dict[str, Any]:
    options: dict[str, Any] = dict(
        size=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
        media_type="application/octet-stream",
        classification="internal",
        context={
            "kind": "goal",
            "goalRef": {"agentId": e.settings.instance_id, "goalId": str(uuid4())},
        },
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    options.update(overrides)
    return artifacts.put(e.identity, artifact or uuid4(), io.BytesIO(data), **options)


def test_explicit_owner_cli_commit_and_restart(prepared: Environment, tmp_path: Path) -> None:
    e, artifact = prepared, uuid4()
    root, source = tmp_path / "volume", tmp_path / "source"
    data = b"opaque\x00content" * 100000
    source.write_bytes(data)
    artifacts = store(e, root)
    args = argparse.Namespace(
        operation="put",
        artifact_id=artifact,
        file=source,
        media_type="application/octet-stream",
        classification="internal",
        context={
            "kind": "goal",
            "goalRef": {"agentId": e.settings.instance_id, "goalId": str(uuid4())},
        },
        delete_by=(datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
        allow_minimal_control=True,
    )
    committed = execute(args, artifacts, e.identity)
    assert committed["state"] == "available" and committed["sizeBytes"] == 1400000
    assert execute(args, artifacts, e.identity) == committed
    artifacts.close()
    restarted = ArtifactStore(e.store.store, root)
    target = tmp_path / "download"
    try:
        assert restarted.manifest(e.identity, artifact) == committed
        execute(
            argparse.Namespace(operation="get", artifact_id=artifact, file=target),
            restarted,
            e.identity,
        )
        assert target.read_bytes() == data and target.stat().st_mode & 0o777 == 0o600
        with pytest.raises(ServiceFault, match="artifact_file_unavailable"):
            execute(
                argparse.Namespace(operation="get", artifact_id=artifact, file=target),
                restarted,
                e.identity,
            )
        with pytest.raises(ServiceFault, match="artifact_stream_required"):
            OriginStore(e.store.store).read(e.identity, artifact)
    finally:
        restarted.close()


@pytest.mark.parametrize("options", [dict(size=4), dict(sha256="f" * 64)])
def test_partial_and_digest_mismatch_never_publish_and_release_quota(
    prepared: Environment, tmp_path: Path, options: dict[str, Any]
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume")
    try:
        with pytest.raises(ServiceFault, match="artifact_.*mismatch"):
            put(e, artifacts, artifact=artifact, **options)
        with pytest.raises(ServiceFault, match="not_found"):
            artifacts.manifest(e.identity, artifact)
        assert not list((tmp_path / "volume").iterdir())
    finally:
        artifacts.close()


def test_incomplete_upload_is_inaccessible_and_concurrent_reservations_are_bounded(
    prepared: Environment, tmp_path: Path
) -> None:
    e, first, second = prepared, uuid4(), uuid4()
    artifacts = store(e, tmp_path / "volume", agent_bytes=67108864)
    ready, second_ready, release = Event(), Event(), Event()
    options: dict[str, Any] = dict(
        size=1,
        sha256=hashlib.sha256(b"x").hexdigest(),
        media_type="text/plain",
        classification="internal",
        context={
            "kind": "goal",
            "goalRef": {"agentId": e.settings.instance_id, "goalId": str(uuid4())},
        },
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
    )

    class Paused(io.BytesIO):
        def __init__(self, value: bytes, event: Event) -> None:
            super().__init__(value)
            self.event = event

        def read(self, size: int | None = -1) -> bytes:
            self.event.set()
            assert release.wait(10)
            return super().read(size)

    try:
        with ThreadPoolExecutor(max_workers=2) as workers:
            pending = workers.submit(
                artifacts.put, e.identity, first, Paused(b"x", ready), **options
            )
            assert ready.wait(5)
            try:
                with pytest.raises(ServiceFault, match="not_found"):
                    artifacts.open(e.identity, first)
                with pytest.raises(ServiceFault, match="artifact_busy"):
                    artifacts.put(e.identity, first, io.BytesIO(b"x"), **options)
                second_upload = workers.submit(
                    artifacts.put, e.identity, second, Paused(b"x", second_ready), **options
                )
                assert second_ready.wait(5)
                with pytest.raises(ServiceFault, match="artifact_capacity"):
                    put(e, artifacts, b"third")
            finally:
                release.set()
            assert pending.result()["state"] == "available"
            assert second_upload.result()["state"] == "available"
    finally:
        artifacts.close()


def test_declared_storage_quota_and_immutable_identity(
    prepared: Environment, tmp_path: Path
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume")
    committed = put(e, artifacts, b"one", artifact=artifact)
    tight = ArtifactStore(e.store.store, tmp_path / "volume", limits=ArtifactLimits(agent_bytes=1))
    try:
        with pytest.raises(ServiceFault, match="artifact_quota"):
            put(e, tight, b"two")
        with pytest.raises(ServiceFault, match="conflict"):
            put(e, artifacts, b"other", artifact=artifact)
        assert artifacts.manifest(e.identity, artifact) == committed
    finally:
        artifacts.close()
        tight.close()


def test_disk_full_and_rename_crash_never_acknowledge(
    prepared: Environment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume")
    rename = os.rename

    def failed(*args: Any, **kwargs: Any) -> None:
        rename(*args, **kwargs)
        raise OSError("synthetic failure after atomic filesystem rename")

    monkeypatch.setattr(os, "rename", failed)
    try:
        with pytest.raises(ServiceFault, match="artifact_storage_unavailable"):
            put(e, artifacts, artifact=artifact)
        with pytest.raises(ServiceFault, match="not_found"):
            artifacts.manifest(e.identity, artifact)
        assert not list((tmp_path / "volume").iterdir())
    finally:
        artifacts.close()


def test_expiry_stops_open_stream_and_symlink_object_never_selects_host_file(
    prepared: Environment, tmp_path: Path
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume")
    try:
        put(
            e,
            artifacts,
            b"abcdef",
            artifact=artifact,
            delete_by=datetime.now(UTC) + timedelta(seconds=2),
        )
        with artifacts.open(e.identity, artifact) as stream:
            assert stream.read(1) == b"a"
            time.sleep(2)
            with pytest.raises(ServiceFault, match="content_expired|artifact_expired"):
                stream.read(1)
        second = put(e, artifacts, b"hidden")
        # Fault injection at the filesystem boundary; no DB internals are asserted.
        files = sorted((tmp_path / "volume").glob("*.blob"), key=lambda path: path.stat().st_mtime)
        files[-1].unlink()
        files[-1].symlink_to("/etc/passwd")
        with pytest.raises(ServiceFault, match="artifact_storage_unavailable"):
            artifacts.open(e.identity, UUID(second["artifactRef"]["artifactId"]))
        with pytest.raises(ServiceFault, match="invalid_request"):
            artifacts.open(e.identity, "../../etc/passwd")  # type: ignore[arg-type]
    finally:
        artifacts.close()


def test_idle_deadline_and_owner_revocation_stop_further_bytes(
    prepared: Environment, tmp_path: Path
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume", idle_seconds=1)
    try:
        put(e, artifacts, b"abcdef", artifact=artifact)
        with artifacts.open(e.identity, artifact) as stream:
            assert stream.read(1) == b"a"
            time.sleep(1.01)
            with pytest.raises(ServiceFault, match="artifact_expired"):
                stream.read(1)
    finally:
        artifacts.close()


def test_file_backed_disclosure_uses_current_original_authority_and_consumed_action(
    disclosure_environment: DisclosureEnvironment, tmp_path: Path
) -> None:
    e = disclosure_environment
    activate_sharing(e)
    base, _, owner, _, _, goal = e.case
    root = tmp_path / "volume"
    root.mkdir(mode=0o700)
    artifacts = ArtifactStore(base.authority.store, root)
    artifact = uuid4()
    data = b"first\x00second" * 6000
    artifacts.put(
        owner,
        artifact,
        io.BytesIO(data),
        size=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
        media_type="application/octet-stream",
        classification="internal",
        context={"kind": "goal", "goalRef": goal["goalRef"]},
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    with base.authority.store.pools.control.begin() as connection:
        content = e.origins.describe(connection, artifact)
    observed: list[bytes] = []

    def deliver(offer: Any, stream: Any) -> None:
        recipient.verify(offer)
        observed.append(stream.read(1))
        e.origins.set_consent(owner, artifact, expected_revision=1, allowed=False)
        stream.read(1)
        pytest.fail("revoked original released another file byte")

    sender, session, recipient = broker(e, content, deliver)
    sender.artifacts = artifacts
    action = uuid4()
    try:
        offer = sender.prepare(session, action, uuid4(), artifact, purpose="work")
        recipient.claim(offer)
        receipt = sender.dispatch(session, action)
        assert receipt.outcome == "unknown" and observed == [b"f"]
        assert sender.dispatch(session, action) == receipt
    finally:
        artifacts.close()


def test_owner_scope_withdrawal_stops_existing_reader(
    prepared: Environment, tmp_path: Path
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume")
    try:
        put(e, artifacts, b"abcdef", artifact=artifact)
        with artifacts.open(e.identity, artifact) as stream:
            assert stream.read(1) == b"a"
            with e.operator.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE control.principals SET scopes=array_remove(scopes,"
                        "'owner:artifact:manage') WHERE principal_id=:id"
                    ),
                    {"id": e.identity.principal_id},
                )
            try:
                with pytest.raises(ServiceFault):
                    stream.read(1)
            finally:
                with e.operator.begin() as connection:
                    connection.execute(
                        text(
                            "UPDATE control.principals SET scopes=array_append(scopes,"
                            "'owner:artifact:manage') WHERE principal_id=:id"
                        ),
                        {"id": e.identity.principal_id},
                    )
    finally:
        artifacts.close()


def test_real_database_commit_failure_removes_renamed_object(
    prepared: Environment, tmp_path: Path
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume")
    with e.operator.begin() as connection:
        connection.exec_driver_sql("""
        CREATE FUNCTION control.artifact_fault() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.state='available' THEN RAISE EXCEPTION 'synthetic artifact commit fault';
        END IF; RETURN NEW; END $$;
        CREATE TRIGGER artifact_fault BEFORE UPDATE ON control.artifacts
        FOR EACH ROW EXECUTE FUNCTION control.artifact_fault();
        """)
    try:
        with pytest.raises(ServiceFault, match="artifact_storage_unavailable"):
            put(e, artifacts, artifact=artifact)
        with pytest.raises(ServiceFault, match="not_found"):
            artifacts.manifest(e.identity, artifact)
        assert not list((tmp_path / "volume").iterdir())
    finally:
        with e.operator.begin() as connection:
            connection.exec_driver_sql(
                "DROP TRIGGER artifact_fault ON control.artifacts; "
                "DROP FUNCTION control.artifact_fault()"
            )
        artifacts.close()


def test_disk_full_during_write_releases_failed_reservation(
    prepared: Environment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    artifacts = store(prepared, tmp_path / "volume")

    def full(*args: Any, **kwargs: Any) -> int:
        raise OSError(errno.ENOSPC, "synthetic full private volume")

    monkeypatch.setattr(os, "write", full)
    try:
        with pytest.raises(ServiceFault, match="artifact_storage_unavailable"):
            put(prepared, artifacts)
        assert not list((tmp_path / "volume").iterdir())
    finally:
        artifacts.close()


def _abrupt_upload(settings: Any, identity: Any, root: Path, artifact: UUID) -> None:
    """Exit without finally blocks to leave a real inaccessible partial object."""
    from mycelial.services.database import DatabasePools
    from mycelial.services.store import ControlStore

    pools = DatabasePools(settings.database, "agent")
    artifacts = ArtifactStore(
        ControlStore(pools, settings), root, limits=ArtifactLimits(total_seconds=2)
    )

    class Crashing(io.BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            if self.tell() > 0:
                os._exit(73)
            return super().read(1)

    artifacts.put(
        identity,
        artifact,
        Crashing(b"xx"),
        size=2,
        sha256=hashlib.sha256(b"xx").hexdigest(),
        media_type="text/plain",
        classification="internal",
        context={
            "kind": "goal",
            "goalRef": {"agentId": settings.instance_id, "goalId": str(uuid4())},
        },
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
    )


def test_abrupt_process_exit_reconciles_partial_after_fixed_deadline(
    prepared: Environment, tmp_path: Path
) -> None:
    import multiprocessing

    e, artifact = prepared, uuid4()
    root = tmp_path / "volume"
    root.mkdir(mode=0o700)
    child = multiprocessing.get_context("spawn").Process(
        target=_abrupt_upload, args=(e.settings, e.identity, root, artifact)
    )
    child.start()
    child.join(10)
    if child.is_alive():
        child.terminate()
        child.join(5)
        pytest.fail("artifact crash fixture exceeded its bound")
    assert child.exitcode == 73
    restarted = ArtifactStore(e.store.store, root)
    try:
        with pytest.raises(ServiceFault, match="not_found"):
            restarted.open(e.identity, artifact)
        assert list(root.glob("*.partial"))
        time.sleep(2.01)
        assert restarted.reconcile(e.identity) == 1
        assert not list(root.iterdir())
        with pytest.raises(ServiceFault, match="not_found"):
            restarted.manifest(e.identity, artifact)
    finally:
        restarted.close()


def test_complete_file_disclosure_is_verified_and_never_replays(
    disclosure_environment: DisclosureEnvironment, tmp_path: Path
) -> None:
    e = disclosure_environment
    activate_sharing(e)
    base, _, owner, _, _, goal = e.case
    root = tmp_path / "volume"
    root.mkdir(mode=0o700)
    artifacts = ArtifactStore(base.authority.store, root)
    artifact, data = uuid4(), b"opaque file\x00" * 6000
    artifacts.put(
        owner,
        artifact,
        io.BytesIO(data),
        size=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
        media_type="application/octet-stream",
        classification="internal",
        context={"kind": "goal", "goalRef": goal["goalRef"]},
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    with base.authority.store.pools.control.begin() as connection:
        content = e.origins.describe(connection, artifact)
    observed: list[bytes] = []
    failures: list[tuple[int, bool]] = []

    def deliver(offer: Any, stream: Any) -> None:
        recipient.verify(offer)
        try:
            while chunk := stream.read():
                observed.append(chunk)
        except ServiceFault as error:
            if error.code != "artifact_digest_mismatch":
                raise
            # A normal transport aborts its receiver and returns after a read
            # failure. A withheld chunk must never count as delivered bytes.
            failures.append((stream.position, stream.complete))

    sender, session, recipient = broker(e, content, deliver)
    sender.artifacts = artifacts
    action = uuid4()
    try:
        offer = sender.prepare(session, action, uuid4(), artifact, purpose="work")
        recipient.claim(offer)
        receipt = sender.dispatch(session, action)
        assert receipt.state == "settled" and receipt.outcome == "delivered"
        assert b"".join(observed) == data
        observed.clear()
        assert sender.dispatch(session, action) == receipt
        assert observed == []
        # Same-length disk corruption survives the open-time length check.
        next(root.glob("*.blob")).write_bytes(b"x" * len(data))
        corrupt_action = uuid4()
        corrupt_offer = sender.prepare(session, corrupt_action, uuid4(), artifact, purpose="work")
        recipient.claim(corrupt_offer)
        corrupt_receipt = sender.dispatch(session, corrupt_action)
        assert corrupt_receipt.outcome == "unknown"
        assert failures == [(65536, False)]
        assert sum(map(len, observed)) == 65536
    finally:
        artifacts.close()


def test_object_and_actual_chunk_limits_are_enforced_before_writing(
    prepared: Environment, tmp_path: Path
) -> None:
    e = prepared
    artifacts = store(e, tmp_path / "volume")
    try:
        with pytest.raises(ServiceFault, match="invalid_request"):
            put(e, artifacts, b"x", size=67108865)

        class Oversized(io.BytesIO):
            def read(self, size: int | None = -1) -> bytes:
                return b"x" * 65537

        with pytest.raises(ServiceFault, match="invalid_artifact_chunk"):
            artifacts.put(
                e.identity,
                uuid4(),
                Oversized(),
                size=1,
                sha256=hashlib.sha256(b"x").hexdigest(),
                media_type="text/plain",
                classification="internal",
                context={
                    "kind": "goal",
                    "goalRef": {"agentId": e.settings.instance_id, "goalId": str(uuid4())},
                },
                delete_by=datetime.now(UTC) + timedelta(minutes=10),
            )
        assert not list((tmp_path / "volume").iterdir())
    finally:
        artifacts.close()


def test_tightened_chunk_bound_preserves_default_read_cli_and_identical_retry(
    prepared: Environment, tmp_path: Path
) -> None:
    e, artifact = prepared, uuid4()
    artifacts = store(e, tmp_path / "volume", chunk_bytes=2)
    context = {
        "kind": "goal",
        "goalRef": {"agentId": e.settings.instance_id, "goalId": str(uuid4())},
    }
    delete_by = datetime.now(UTC) + timedelta(minutes=10)
    try:
        first = put(
            e, artifacts, b"abcdef", artifact=artifact, context=context, delete_by=delete_by
        )
        assert (
            put(e, artifacts, b"abcdef", artifact=artifact, context=context, delete_by=delete_by)
            == first
        )
        with artifacts.open(e.identity, artifact) as source:
            assert source.read() == b"ab"
            assert source.read() == b"cd"
            assert source.read() == b"ef"
        output = tmp_path / "out"
        execute(
            argparse.Namespace(operation="get", artifact_id=artifact, file=output),
            artifacts,
            e.identity,
        )
        assert output.read_bytes() == b"abcdef"
    finally:
        artifacts.close()
