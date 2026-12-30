"""Drill a crash in a drain, an image rollback and a forward repair with real images."""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from operator import itemgetter
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services import backup_configuration, control_exports
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import SCHEMA_REVISION
from mycelial.services.schema_migration import CLOSED
from mycelial.services.settings import ServiceSettings
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    request_with_disclosure,
)
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tests.integration.test_workers_postgres import install_worker, run_slow_task
from tests.test_upgrades import run_cli, write
from tools.identity_fixture import real_services_host, write_private
from tools.native_host import process_mode
from tools.next_build_fixture import build_next_image, run_in_image
from tools.restore_snapshot_fixture import create_snapshot_archive
from tools.restore_successor_fixture import write_settings
from tools.service_fixture import start_service, wait_for_service_ready

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A39", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_UPGRADE_INTEGRATION") != "1" or not real_services_host(),
        reason="requires explicit real service upgrade qualification",
    ),
    pytest.mark.skipif(process_mode(), reason="an image rollback needs container images"),
]


@pytest.fixture
def later_images() -> Iterator[dict[str, tuple[str, str]]]:
    """Build three later releases: compatible, defective and repaired."""
    image, suffix = os.environ["MYCELIAL_SERVICE_IMAGE"], uuid4().hex[:12]
    images = {}
    try:
        for name, steps in {
            "compatible": ("expand",),
            "defective": ("expand", "backfill", "broken"),
            "repaired": ("expand", "backfill", "contract"),
        }.items():
            images[name] = build_next_image(image, f"mycelial-{name}:{suffix}", *steps)
        yield images
    finally:
        for tag, _ in images.values():
            subprocess.run(
                ["docker", "rmi", "--force", tag],  # noqa: S607
                capture_output=True,
                check=False,
            )


class Drill:
    """Hold one agent and the facts that no upgrade or rollback may change."""

    def __init__(self, e: WorkEnvironment, settings: ServiceSettings, path: Path) -> None:
        self.e, self.settings, self.path = e, settings, path
        self.fixture = e.disclosure.case[0].fixture
        name = settings.database.name.removeprefix("service_")
        self.migrator = settings.database.model_copy(
            update={
                "role": f"migrator_{name}",
                "password_file": str(self.fixture.directory / f"{name}.migrator.password"),
            }
        )
        password = path / "exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        self.exporter = settings.database.model_copy(
            update={"role": f"exporter_{uuid4().hex[:8]}", "password_file": str(password)}
        )
        provision_backup_exporter(
            self.fixture.operator_settings().model_copy(update={"name": self.exporter.name}),
            self.exporter,
        )
        write_settings(path / "migrator.toml", self.migrator)

    def migrate(self, image: str, *backup: str) -> tuple[int, Any]:
        """Run the migration command of this image."""
        done = run_in_image(
            image,
            "database",
            "migrate",
            "--migrator",
            str(self.path / "migrator.toml"),
            "--runtime-role",
            self.settings.database.role,
            *backup,
            directories=(self.path, self.fixture.directory),
            user=f"{os.getuid()}:{os.getgid()}",
        )
        return done.returncode, json.loads(done.stdout) if not done.returncode else done.stderr

    def backup(self) -> list[str]:
        archive = create_snapshot_archive(
            self.settings, self.exporter, self.path / f"backup-{uuid4().hex}", definitions=True
        )
        profile = write_settings(self.path / f"{archive.backup_id}.toml", archive.settings)
        return ["--backup-config", str(profile), "--backup-id", str(archive.backup_id)]

    def rows(self, statement: str) -> list[tuple[Any, ...]]:
        with self.e.operator.begin() as connection:
            return [tuple(row) for row in connection.execute(text(statement))]

    def facts(self, client: WorkerClient, task: UUID) -> dict[str, Any]:
        """Read the task as its owner, and the stored identities behind it."""
        view = client.task(task)
        return {
            "lifecycle": view["lifecycle"],
            "progress": view["progress"],
            "execution": view["executionObservation"]["state"],
            "contracts": self.rows("SELECT * FROM control.work_contracts ORDER BY name,version"),
            "terms": self.rows("SELECT record->'acceptedTerms' FROM control.work_tasks"),
            "jobs": self.rows(
                "SELECT job_id,session_active,session_sha256 FROM control.worker_jobs"
            ),
            "capacity": self.rows("SELECT running,return_reserved FROM control.work_capacity"),
        }

    def usage(self) -> tuple[Any, ...]:
        return self.rows(
            "SELECT s.control_bytes,s.payload_bytes,d.receipt_sequence "
            "FROM control.storage_usage s,control.delivery_usage d"
        )[0]

    def declined(self) -> None:
        """A new request for the drained contract gets the planned answer."""
        message, permission = request_with_disclosure(
            self.e, accept_seconds=60, complete_seconds=150
        )
        self.e.client.deliver(message, disclosure_receipt=permission)
        answer = decided(self.e, UUID(message["payload"]["requestId"]))
        assert (answer["decision"], answer.get("decline")) == (
            "declined",
            {"code": "contract_unavailable"},
        )

    def refused_start(self, container: str) -> None:
        """This image must end by itself instead of using the database."""
        self.fixture.docker("start", container)
        deadline = time.monotonic() + 30
        while self.fixture.docker("inspect", "--format", "{{.State.Running}}", container) == "true":
            assert time.monotonic() < deadline
            time.sleep(0.2)
        assert self.fixture.docker("inspect", "--format", "{{.State.ExitCode}}", container) != "0"


@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 60, "candidates": 3, "completion": 600, "outstanding": 8}],
    indirect=True,
)
def test_a_crashed_drain_a_rollback_and_a_repair_keep_the_uncertain_work(
    work_environment: WorkEnvironment,
    later_images: dict[str, tuple[str, str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    image = os.environ["MYCELIAL_SERVICE_IMAGE"]
    tmp_path.chmod(0o700)
    settings, registration = install_worker(e, "slow")
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, image)
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    drill = Drill(e, settings, tmp_path)
    old = ""
    try:
        task = run_slow_task(e, client, complete_seconds=560)
        # Plan the drain while the task runs, then lose the service in the middle of it.
        manifest = write(
            tmp_path / "manifest.json",
            {
                "version": 1,
                "handlers": [
                    {"handlerRef": registration["handlerRef"], "dependencies": ["library:echo"]}
                ],
            },
        )
        installed = [
            "--contracts",
            str(settings.work_contract_profile),
            "--catalog",
            str(settings.worker_catalog),
            "--manifest",
            str(manifest),
        ]
        planned = run_cli(
            "plan", *installed, "--change", "library:echo", "--output", str(tmp_path / "plan")
        )
        assert planned.returncode == 0, planned.stderr
        fixture.docker("kill", e.container)
        drained = settings.model_copy(
            update={"work_contract_profile": str(tmp_path / "plan" / "work-contracts.json")}
        )
        old = e.container = start_service(fixture, drained, image)
        deadline = time.monotonic() + 40
        while client.task(task).get("progress") != "recovering":
            assert time.monotonic() < deadline
            time.sleep(0.2)
        before = drill.facts(client, task)
        assert before["execution"] == "unknown"
        write_settings(tmp_path / "runtime.toml", settings.database)

        def unsettled() -> None:
            """The unknown result blocks the activation on each build."""
            record = ["--plan", str(tmp_path / "plan" / "upgrade-plan.json")]
            record += ["--database", str(tmp_path / "runtime.toml")]
            status = run_cli("status", *record)
            assert status.returncode == 5, status.stderr
            left = json.loads(status.stdout)["unsettled"]
            # The old process is gone, but the task with the unknown result stays open.
            assert (left["openTasks"], left["activeWorkerSessions"]) == (1, 0)
            contracts = ["--contracts", str(tmp_path / "plan" / "work-contracts.json")]
            output = tmp_path / f"active-{uuid4().hex}"
            refused = run_cli(
                "activate", *record, *contracts, *installed[2:], "--output", str(output)
            )
            assert (refused.returncode, refused.stderr) == (
                5,
                "Upgrade operation failed: upgrade_unsettled.\n",
            )
            assert not output.exists()

        unsettled()
        drill.declined()

        # The compatible release adds a table, takes over and works.
        compatible, revision = later_images["compatible"]
        fixture.docker("stop", "--time", "5", old)
        used = drill.usage()
        code, result = drill.migrate(compatible, *drill.backup())
        assert code == 0, result
        assert result["currentRevision"] == revision
        newer = e.container = start_service(fixture, drained, compatible)
        assert drill.facts(client, task) == before
        drill.declined()
        assert drill.usage() > used

        # Roll back: the same old container starts again on the new schema.
        fixture.docker("stop", "--time", "5", newer)
        used = drill.usage()
        fixture.docker("start", old)
        wait_for_service_ready(fixture, drained, old)
        e.container = old
        assert drill.facts(client, task) == before
        drill.declined()
        assert drill.usage() > used
        assert drill.rows("SELECT version_num FROM control.alembic_version") == [(revision,)]
        unsettled()
        # A closing release may not start while the old container works.
        for module in (control_exports, backup_configuration):
            monkeypatch.setattr(module, "SCHEMA_REVISION", revision)
        early = drill.migrate(later_images["repaired"][0], *drill.backup())
        assert early == (5, "Database operation failed: migration_service_connected.\n")
        assert drill.facts(client, task) == before
        fixture.docker("stop", "--time", "5", old)
        used = drill.usage()

        # Only the build of this schema can back it up, so this is the newer one's backup.
        backup = drill.backup()
        # A defective release fails after its backfill. No build may work now.
        code, failure = drill.migrate(later_images["defective"][0], *backup)
        assert (code, failure) == (7, "Database operation failed: operator_migration_failed.\n")
        assert drill.rows("SELECT version_num FROM control.alembic_version") == [(CLOSED,)]
        drill.refused_start(old)
        drill.refused_start(newer)
        assert drill.usage() == used

        # The repaired release continues, and the unknown work is still unknown.
        repaired, revision = later_images["repaired"]
        # Two operators start it at the same time: only one of them may change the database.
        with ThreadPoolExecutor(2) as pool:
            ends = sorted(pool.map(drill.migrate, (repaired, repaired)), key=itemgetter(0))
        code, result = ends[0]
        assert code == 0, result
        assert ends[1][0] == 0 or ends[1] == (
            5,
            "Database operation failed: migration_in_progress.\n",
        )
        assert (result["sourceRevision"], result["currentRevision"]) == (
            later_images["compatible"][1],
            revision,
        )
        assert drill.rows("SELECT count(*) FROM drill.items WHERE changes<>1") == [(0,)]
        drill.refused_start(old)
        drill.refused_start(newer)
        e.container = start_service(fixture, drained, repaired)
        assert drill.facts(client, task) == before
        drill.declined()
        assert drill.usage() > used
        unsettled()
        assert SCHEMA_REVISION != revision
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)
