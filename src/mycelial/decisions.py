"""Validate proposals from installed, credential-free decision workers.

These results are never work permits. Callers still enforce current context,
membership, policy, destination eligibility and single-use approvals themselves.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import rfc8785

from mycelial.broker import OperationRegistry
from mycelial.launcher import InstalledContainer
from mycelial.launcher_http import RestrictedProcess
from mycelial.schema_validation import validate_instance
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerHandler
from mycelial.trusted_process import ProcessOutcome, TrustedProcess, WorkerNotStarted
from mycelial.worker_limits import decision_seconds

OUTPUT_SCHEMAS = {
    "policy_check": "PolicyCheckOutput",
    "planning_condition": "ConditionCheckOutput",
    "goal_check": "ConditionCheckOutput",
    "result_validator": "ValidatorOutput",
    "schema_validator": "ValidatorOutput",
    "planner": "PlannerOutput",
    "adapter": "AdapterOutput",
    "ranker": "RankerOutput",
}
DECISION_BYTES = 65536


@dataclass(frozen=True)
class DecisionResult:
    """Separate usable typed output from errors and independently observed stopping."""

    state: str
    output: dict[str, Any] | None = None
    reason: str = "decision_failed"
    process: ProcessOutcome | None = None


def failed_decision(role: str, process: ProcessOutcome | None = None) -> DecisionResult:
    """Errors never allow policy, satisfy conditions or assert validator correctness."""
    if process is not None:
        # Failed validation may follow a successful process exit. Retain only
        # stopping evidence, so the raw output is not a second result surface.
        process = ProcessOutcome(
            process.execution, reason=process.reason, worker_instance=process.worker_instance
        )
    state = (
        "deny"
        if role == "policy_check"
        else ("unverified" if role in {"schema_validator", "result_validator"} else "error")
    )
    return DecisionResult(state, process=process)


class DecisionRunner:
    """Use the existing isolated job channel with no protected-action callback."""

    def __init__(
        self,
        restricted: RestrictedProcess | None = None,
        *,
        operations: OperationRegistry | None = None,
    ) -> None:
        """Require the configured mTLS launcher for every container handler."""
        self.restricted = restricted
        self.operations = operations

    def run(
        self,
        handler: WorkerHandler,
        job: dict[str, Any],
        value: Any,
        *,
        guard: Callable[[], None],
    ) -> DecisionResult:
        """Validate both schemas and current authority before returning any decision.

        Input is an installed caller's explicitly minimised JSON context. No secret
        resolver, socket, model credential or action adapter is available here.
        The service store supplies the durable one-attempt and capacity fence.
        """
        role = handler.registration["role"]
        job = dict(job)
        outcome = None
        dispatched = False
        try:
            validate_record("WorkerJob", job)
            maximum = decision_seconds(role)
            job["decisionSeconds"] = min(maximum, job.get("decisionSeconds", maximum))
            if (
                role not in OUTPUT_SCHEMAS
                or job["role"] != role
                or job["handlerRef"] != handler.registration["handlerRef"]
                or job["launchProfileRef"] != handler.registration["launchProfileRef"]
                or handler.adapters
                or job["inputRefs"]
                or "checkpointRef" in job
                or "contractRef" in job
                or len(rfc8785.dumps(value)) > DECISION_BYTES
            ):
                raise ServiceFault("invalid_request", 400)
            guard()
            validate_instance(handler.registration["inputSchema"], value)
            guard()
            if isinstance(handler.process, InstalledContainer):
                if self.restricted is None:
                    raise ServiceFault("restricted_profile_unavailable")
                dispatched = True
                outcome = self.restricted.run(handler.process, job, value, guard=guard)
            else:
                dispatched = True
                outcome = TrustedProcess().run(handler.process, job, value, guard=guard)
            if outcome.execution != "completed":
                return failed_decision(role, outcome)
            output = outcome.output
            if not isinstance(output, dict) or len(rfc8785.dumps(output)) > DECISION_BYTES:
                raise ServiceFault("invalid_request", 400)
            validate_record(OUTPUT_SCHEMAS[role], output)
            validate_instance(handler.registration["outputSchema"], output)
            if role == "adapter":
                if self.operations is None:
                    raise ServiceFault("operation_unavailable", 403)
                manifest = self.operations.resolve(output["adapterRef"])
                manifest.destination(output["path"])
                validate_instance(manifest.input_schema, output["parameters"])
            if role == "ranker":
                # Ranking cannot introduce participants omitted by the caller's
                # already authorised candidate filter, or exclude lack of history.
                candidates = value["candidateIds"]
                if (
                    not isinstance(candidates, list)
                    or len(candidates) > 3
                    or set(output["orderedCandidates"]) != set(candidates)
                    or len(candidates) != len(set(candidates))
                ):
                    raise ServiceFault("invalid_request", 400)
            guard()
            if datetime.now(UTC) >= datetime.fromisoformat(job["completeBy"]):
                raise ServiceFault("authority_expired", 403)
            return DecisionResult("valid", output, "decision_valid", outcome)
        except WorkerNotStarted:
            outcome = ProcessOutcome(
                "not_started", worker_instance="runtime-never-started:" + job["jobId"]
            )
            return failed_decision(role, outcome)
        except ServiceFault, OSError, ValueError, TypeError, KeyError:
            if not dispatched:
                outcome = ProcessOutcome(
                    "not_started", worker_instance="runtime-never-started:" + job["jobId"]
                )
            return failed_decision(role, outcome)
