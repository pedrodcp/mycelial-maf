"""Qualify durable private-volume removal through real artifact admission and SQL."""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import text

from mycelial.services.retention_files import ArtifactCleanup
from mycelial.services.settings import ServiceFault
from tests.integration.test_artifacts_postgres import put, store
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_retention_postgres import retained_owner

__all__ = ["environment", "retained_owner"]
pytestmark = [
    pytest.mark.acceptance("A19", "A72", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RETENTION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit PostgreSQL private-volume retention qualification",
    ),
]


def reserved(e: Environment, artifact: UUID) -> int:
    """Observe the durable capacity journal independently of filesystem disappearance."""
    with e.operator.begin() as connection:
        return int(
            connection.execute(
                text("SELECT reserved_bytes FROM control.artifacts WHERE artifact_id=:id"),
                {"id": artifact},
            ).scalar_one()
        )


def test_expiry_cleanup_preserves_tombstone_and_never_follows_symlinks(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    e, root = retained_owner, tmp_path / "volume"
    artifacts = store(e, root)
    cleanup = ArtifactCleanup(e.store.store, root)
    try:
        live = put(e, artifacts, delete_by=datetime.now(UTC) + timedelta(minutes=1))
        live_id = UUID(live["artifactRef"]["artifactId"])
        with e.pools.ordinary.begin() as connection:
            assert not cleanup.clean(connection, live_id).removed
        assert reserved(e, live_id) > 0
        live_files = set(root.glob("*.blob"))
        committed = put(e, artifacts, delete_by=datetime.now(UTC) + timedelta(seconds=1))
        artifact = UUID(committed["artifactRef"]["artifactId"])
        token_file = next(iter(set(root.glob("*.blob")) - live_files))
        sentinel = tmp_path / "unrelated"
        sentinel.write_bytes(b"outside volume")
        token_file.unlink()
        token_file.symlink_to(sentinel)
        # The expiring object's setup may itself cross its one-second bound.
        # Unexpired denial was independently checked on the live object above.
        time.sleep(1.1)
        with e.pools.ordinary.begin() as connection:
            result = cleanup.clean(connection, artifact)
        assert result.removed and result.reason_code == "durable_local_removal"
        assert not token_file.is_symlink() and sentinel.read_bytes() == b"outside volume"
        assert reserved(e, artifact) == 0
        with pytest.raises(ServiceFault):
            artifacts.manifest(e.identity, artifact)
        # Cleanup cannot make this immutable artifact identity admissible again.
        with pytest.raises(ServiceFault):
            put(e, artifacts, artifact=artifact)
    finally:
        cleanup.close()
        artifacts.close()


@pytest.mark.parametrize("operation", ["unlink", "fsync"])
def test_failed_removal_preserves_quota_and_restart_finishes_missing_names(
    retained_owner: Environment,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    e, root = retained_owner, tmp_path / "volume"
    artifacts = store(e, root)
    cleanup = ArtifactCleanup(e.store.store, root)
    try:
        committed = put(e, artifacts, delete_by=datetime.now(UTC) + timedelta(seconds=1))
        artifact = UUID(committed["artifactRef"]["artifactId"])
        capacity = reserved(e, artifact)
        assert capacity > 0
        time.sleep(1.1)
        original = getattr(os, operation)

        def fail(*args: Any, **kwargs: Any) -> Any:
            descriptor = args[0] if operation == "fsync" else kwargs.get("dir_fd")
            if descriptor == cleanup.volume.fd:
                raise OSError("private-error-must-not-escape")
            return original(*args, **kwargs)

        with monkeypatch.context() as fault:
            fault.setattr(os, operation, fail)
            with e.pools.ordinary.begin() as connection:
                result = cleanup.clean(connection, artifact)
        assert not result.removed and result.reason_code == "artifact_removal_failed"
        assert reserved(e, artifact) == capacity
        cleanup.close()
        cleanup = ArtifactCleanup(e.store.store, root)
        with e.pools.ordinary.begin() as connection:
            result = cleanup.clean(connection, artifact)
        assert result.removed and not list(root.iterdir())
        assert reserved(e, artifact) == 0
    finally:
        cleanup.close()
        artifacts.close()


def test_database_finalization_failure_rolls_back_reservation_until_retry(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    e, root = retained_owner, tmp_path / "volume"
    artifacts = store(e, root)
    cleanup = ArtifactCleanup(e.store.store, root)
    committed = put(e, artifacts, delete_by=datetime.now(UTC) + timedelta(seconds=1))
    artifact = UUID(committed["artifactRef"]["artifactId"])
    capacity = reserved(e, artifact)
    # A trusted fixture injects loss of SQL finalization after durable unlink.
    # The production runtime role receives no DDL or general DELETE privilege.
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "CREATE FUNCTION control.test_artifact_cleanup_fault() RETURNS trigger "
                "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected cleanup fault'; END $$"
            )
        )
        connection.execute(
            text(
                "CREATE TRIGGER test_artifact_cleanup_fault BEFORE DELETE ON payload.artifacts "
                "FOR EACH ROW EXECUTE FUNCTION control.test_artifact_cleanup_fault()"
            )
        )
    try:
        from sqlalchemy.exc import SQLAlchemyError

        time.sleep(1.1)
        with pytest.raises(SQLAlchemyError), e.pools.ordinary.begin() as connection:
            cleanup.clean(connection, artifact)
        assert not list(root.iterdir()) and reserved(e, artifact) == capacity
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("DROP TRIGGER test_artifact_cleanup_fault ON payload.artifacts")
            )
            connection.execute(text("DROP FUNCTION control.test_artifact_cleanup_fault()"))
        cleanup.close()
        artifacts.close()
    restarted = ArtifactCleanup(e.store.store, root)
    try:
        with e.pools.ordinary.begin() as connection:
            result = restarted.clean(connection, artifact)
        assert result.removed and reserved(e, artifact) == 0
    finally:
        restarted.close()


def test_interrupted_staging_keeps_reservation_until_fixed_admission_deadline(
    retained_owner: Environment,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from uuid import uuid4

    e, root, artifact = retained_owner, tmp_path / "volume", uuid4()
    artifacts = store(e, root, total_seconds=1)
    cleanup = ArtifactCleanup(e.store.store, root)
    original = os.unlink

    def fail_unlink(*args: Any, **kwargs: Any) -> Any:
        if kwargs.get("dir_fd") == artifacts.volume.fd:
            raise OSError("injected interrupted staging cleanup")
        return original(*args, **kwargs)

    try:
        with monkeypatch.context() as fault:
            fault.setattr(os, "unlink", fail_unlink)
            with pytest.raises(ServiceFault, match="artifact_storage_unavailable"):
                put(e, artifacts, artifact=artifact, sha256="f" * 64)
        assert list(root.glob("*.partial")) and reserved(e, artifact) > 0
        # There is no registered original yet: only the immutable admission's
        # trusted due_by can authorize cleanup of this inaccessible staging phase.
        time.sleep(1.1)
        with e.pools.ordinary.begin() as connection:
            result = cleanup.clean(connection, artifact)
        assert result.removed and reserved(e, artifact) == 0
        assert not list(root.iterdir())
    finally:
        cleanup.close()
        artifacts.close()


def test_policy_decrease_during_upload_cannot_be_undone_before_publish(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    import hashlib
    import io
    from uuid import uuid4

    from mycelial.services.retention_ledger import RetentionLedger

    e, root, artifact = retained_owner, tmp_path / "volume", uuid4()
    artifacts = store(e, root)
    with e.operator.begin() as connection:
        original = connection.execute(
            text("SELECT input_seconds FROM control.retention_policy")
        ).scalar_one()

    class PolicyChange(io.BytesIO):
        changed = False

        def read(self, size: int | None = -1) -> bytes:
            if not self.changed:
                self.changed = True
                with e.operator.begin() as connection:
                    connection.execute(text("UPDATE control.retention_policy SET input_seconds=3"))
                with e.operator.begin() as connection:
                    connection.execute(
                        text("UPDATE control.retention_policy SET input_seconds=:seconds"),
                        {"seconds": original},
                    )
            return super().read(size)

    try:
        data = b"original authenticated upload"
        manifest = artifacts.put(
            e.identity,
            artifact,
            PolicyChange(data),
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
        collected = datetime.fromisoformat(manifest["retention"]["collectedAt"])
        with e.pools.ordinary.begin() as connection:
            bound = RetentionLedger(e.store.store).bound(connection, artifact)
        assert bound <= collected + timedelta(seconds=3)
        # The immutable upload binding still works while the shortened local
        # origin remains available; neither a new first clock nor a fresh cap.
        with artifacts.open(e.identity, artifact) as reader:
            assert reader.read() == data
        time.sleep(max(0, (bound - datetime.now(UTC)).total_seconds()) + 0.1)
        with pytest.raises(ServiceFault):
            artifacts.manifest(e.identity, artifact)
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds"),
                {"seconds": original},
            )
        artifacts.close()
