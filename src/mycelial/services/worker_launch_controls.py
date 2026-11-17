"""Retain only frozen launch control facts, excluding inputs and session authenticators."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mycelial.services.contracts import validate_record
from mycelial.services.control_backup_v29 import JOB, SESSION, TASK
from mycelial.services.control_values import project_control_value, validate_control_value
from mycelial.services.settings import ServiceFault

TASK_CONTROL_PROFILE = {
    "task_id": "uuid",
    "requester_id": "uuid",
    "request_id": "uuid",
    "input_received": "bool",
    "input_sha256": "digest",
    "input_delete_by": "time",
    "input_collected_at": "time",
    "record": TASK,
}


def task_control_row(source: dict[str, Any]) -> dict[str, Any]:
    """Select a safe source row before dropping any private source values into custody."""
    row: dict[str, Any] = {}
    for field, profile in TASK_CONTROL_PROFILE.items():
        value = source[field]
        if isinstance(value, UUID):
            value = str(value)
        elif isinstance(value, datetime):
            value = value.astimezone(UTC).isoformat().replace("+00:00", "Z")
        row[field] = project_control_value(value, profile)
    validate_control_value(row, TASK_CONTROL_PROFILE)
    return row


def _task(value: dict[str, Any]) -> None:
    if set(value) != set(TASK_CONTROL_PROFILE):
        raise ValueError("invalid_launch_task_controls")
    validate_control_value(value, TASK_CONTROL_PROFILE)
    required = {
        "taskRef",
        "requesterAgentId",
        "revision",
        "updatedAt",
        "acceptedTerms",
        "lifecycle",
        "progress",
        "waitReasons",
        "executionObservation",
        "cancellation",
    }
    if not isinstance(value["record"], dict) or not required <= set(value["record"]):
        raise ValueError("invalid_launch_task_controls")
    view = value["record"]
    if any(view[field] is None for field in required) or any(
        not isinstance(view[field], dict)
        for field in ("taskRef", "acceptedTerms", "executionObservation", "cancellation")
    ):
        raise ValueError("invalid_launch_task_controls")


class LaunchRecoveryFacts(BaseModel):
    """Bind the exact safe before-state to the independently signed first intent."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    beforeTask: dict[str, Any]

    @model_validator(mode="after")
    def valid(self) -> LaunchRecoveryFacts:
        """Reject omitted row columns and fields outside the frozen safe catalogue."""
        _task(self.beforeTask)
        return self


class LaunchStorage(BaseModel):
    """Record a historical aggregate, never remaining admission authority."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    controlBytes: int = Field(ge=0, le=2**53 - 1)
    payloadBytes: int = Field(ge=0, le=2**53 - 1)


class LaunchControlObservation(BaseModel):
    """Observe safe launch after-state without the private task or channel verifier."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    afterTask: dict[str, Any]
    job: dict[str, Any]
    session: dict[str, Any]
    beforeCapacityRevision: int = Field(ge=0, le=2**53 - 1)
    afterCapacityRevision: int = Field(ge=0, le=2**53 - 1)
    beforeStorage: LaunchStorage
    afterStorage: LaunchStorage
    controlChargeBytes: int = Field(default=131072, ge=131072, le=131072)
    payloadChargeBytes: int = Field(default=16777216, ge=16777216, le=16777216)

    @model_validator(mode="after")
    def valid(self) -> LaunchControlObservation:
        """Keep records closed and charge the job, output reservation and bounded relay."""
        _task(self.afterTask)
        validate_control_value(self.job, JOB)
        validate_control_value(self.session, SESSION)
        try:
            validate_record("WorkerJob", self.job)
            validate_record("JobSessionRecord", self.session)
        except ServiceFault:
            raise ValueError("invalid_launch_controls") from None
        if (
            self.afterStorage.controlBytes
            != self.beforeStorage.controlBytes + self.controlChargeBytes
            or self.afterStorage.payloadBytes
            != self.beforeStorage.payloadBytes + self.payloadChargeBytes
        ):
            raise ValueError("invalid_launch_storage_controls")
        return self
