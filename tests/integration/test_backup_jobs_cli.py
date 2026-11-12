"""Exercise local scheduled-backup jobs through the installed operator CLI."""

from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from tests.integration.test_backup_creation_postgres import creation_inputs, environment

__all__ = ["creation_inputs", "environment"]
pytestmark = pytest.mark.skipif(
    os.environ.get("MYCELIAL_BACKUP_JOB_INTEGRATION") != "1" or platform.system() != "Linux",
    reason="requires installed PostgreSQL exporter and explicitly provisioned maintained age",
)


def _write_job(values: dict[str, Any], path: Path) -> None:
    """Reference synthetic operator secrets outside the encrypted backup directory."""
    settings = values["settings"].model_dump(exclude_none=True)
    settings["configuration_retention_seconds"] = values[
        "environment"
    ].settings.configuration_retention_seconds
    lines = [
        "version = 1",
        f"age_binary = {json.dumps(str(values['age']))}",
        f"recipients = [{json.dumps(values['recipient'])}]",
        f"signing_key_file = {json.dumps(str(values['signing_key']))}",
        'signing_key_id = "creation-owner-2026"',
        f"lock_file = {json.dumps(str(values['lock_file']))}",
        "[backup]",
    ]
    lines.extend(f"{key} = {json.dumps(value)}" for key, value in settings.items())
    lines.append("[backup.configuration_database]")
    lines.extend(
        f"{key} = {json.dumps(value)}" for key, value in values["exporter"].model_dump().items()
    )
    path.write_text("\n".join(lines) + "\n")
    path.chmod(0o600)


def test_operator_job_creates_and_verifies_real_encrypted_control_export(
    creation_inputs: dict[str, Any], tmp_path: Path
) -> None:
    """One protected job profile drives creation and independent authentication."""
    values = creation_inputs
    config = tmp_path / "backup-job.toml"
    _write_job(values, config)
    command = [sys.executable, "-m", "mycelial", "backup"]
    created = subprocess.run(
        [*command, "create", "--config", str(config)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert created.returncode == 0, created.stderr
    result = json.loads(created.stdout)
    backup_id = str(UUID(result["backupId"]))
    assert result["status"] == "created"
    verified = subprocess.run(
        [*command, "verify", "--config", str(config), "--backup-id", backup_id],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert verified.returncode == 0, verified.stderr
    assert json.loads(verified.stdout) == {
        "backupId": backup_id,
        "status": "authenticated",
        "deleteBy": result["deleteBy"],
    }
    plaintext = subprocess.run(
        [
            str(values["age"]),
            "-d",
            "-i",
            str(values["identity"]),
            str(values["directory"] / f"{backup_id}.age"),
        ],
        capture_output=True,
        check=True,
        timeout=15,
    ).stdout
    rows = [json.loads(line) for line in plaintext.splitlines()]
    assert rows[0]["table"] == "__header__"
    assert any(row["table"] == "instance" for row in rows)
    assert any(row["table"] == "principals" for row in rows)
    assert not any(row["table"] == "configuration_bodies" for row in rows)
    assert {path.name for path in values["directory"].iterdir()} == {
        f"{backup_id}.age",
        f"{backup_id}.manifest.json",
        f"{backup_id}.sig",
        f"agent-{values['settings'].authority_id}.status.json",
        f"agent-{values['settings'].authority_id}.job.lock",
    }
    assert values["signing_key"].read_text().strip() not in created.stdout + created.stderr


def test_operator_status_persists_failed_attempt_without_claiming_old_copy_meets_rpo(
    creation_inputs: dict[str, Any], tmp_path: Path
) -> None:
    """A later process sees the failed job and the still-authentic previous copy."""
    values = creation_inputs
    config = tmp_path / "backup-job.toml"
    _write_job(values, config)
    command = [sys.executable, "-m", "mycelial", "backup"]
    created = subprocess.run(
        [*command, "create", "--config", str(config)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert created.returncode == 0, created.stderr
    previous = json.loads(created.stdout)
    secret = "synthetic-invalid-signing-secret-must-not-be-disclosed"  # noqa: S105 -- synthetic.
    values["signing_key"].write_text(secret)
    failed = subprocess.run(
        [*command, "create", "--config", str(config)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert failed.returncode != 0
    verified = subprocess.run(
        [*command, "verify", "--config", str(config), "--backup-id", previous["backupId"]],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert verified.returncode == 0, verified.stderr
    status = subprocess.run(
        [*command, "status", "--config", str(config)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert status.returncode == 0, status.stderr
    report = json.loads(status.stdout)
    assert set(report) == {"version", "authorityRef", "latestAttempt", "latestVerified", "rpoMet"}
    assert report["version"] == 1
    assert report["authorityRef"] == {
        "kind": "agent",
        "id": values["settings"].authority_id,
    }
    assert report["latestVerified"] == {
        "backupId": previous["backupId"],
        "deleteBy": previous["deleteBy"],
    }
    assert report["rpoMet"] is False
    attempt = report["latestAttempt"]
    assert set(attempt) == {"status", "startedAt", "completedAt", "failureCode"}
    assert attempt["status"] == "failed"
    assert attempt["failureCode"] == "backup_creation_failed"
    assert datetime.fromisoformat(attempt["startedAt"]) <= datetime.fromisoformat(
        attempt["completedAt"]
    )
    assert secret not in failed.stdout + failed.stderr + status.stdout + status.stderr
    assert "Traceback" not in failed.stderr + status.stderr


def test_host_backup_round_runs_registered_profiles_through_installed_cli(
    creation_inputs: dict[str, Any], tmp_path: Path
) -> None:
    """One host round creates a real copy and reports durable per-authority status."""
    values = creation_inputs
    profiles = tmp_path / "profiles"
    profiles.mkdir(mode=0o700)
    _write_job(values, profiles / "owner.toml")
    command = [sys.executable, "-m", "mycelial", "backup"]
    completed = subprocess.run(
        [*command, "run", "--profiles-dir", str(profiles)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout) == {
        "status": "succeeded",
        "attempted": 1,
        "succeeded": 1,
        "failed": 0,
    }
    status = subprocess.run(
        [*command, "status", "--config", str(profiles / "owner.toml")],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert status.returncode == 0, status.stderr
    record = json.loads(status.stdout)
    assert record["latestAttempt"]["status"] == "succeeded"
    assert record["rpoMet"] is True
    backup_id = str(UUID(record["latestVerified"]["backupId"]))
    assert (values["directory"] / f"{backup_id}.age").is_file()
