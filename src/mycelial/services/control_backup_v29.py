"""Freeze the v29 control-backup table and nested-field classification.

This versioned catalogue is shared by its migration and the streaming reader.
Later schema versions must extend a new catalogue, not silently change the SQL
of an already applied migration. Only eligible configuration bodies are exported
whole; every other JSON value is reconstructed from named, typed control fields.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

REF = {"name": "identity", "version": "identity", "sha256": "digest"}
GOAL_REF = {"agentId": "uuid", "goalId": "uuid"}
TASK_REF = {"agentId": "uuid", "taskId": "uuid"}
ARTIFACT_REF = {"ownerAgentId": "uuid", "artifactId": "uuid", "sha256": "digest"}
CONTRACT_REF = {"providerAgentId": "uuid", **REF}
UNIT_REF = {"authorityAgentId": "uuid", "goalId": "uuid", "allocationId": "uuid"}
ROLES = (
    "capability",
    "planner",
    "planning_condition",
    "goal_check",
    "result_validator",
    "schema_validator",
    "policy_check",
    "adapter",
    "ranker",
)
CONTEXT = {
    "kind": ("task", "goal", "request", "configuration"),
    "taskRef": TASK_REF,
    "rootGoalRef": GOAL_REF,
    "goalRef": GOAL_REF,
    "requestId": "uuid",
    "operationId": "uuid",
    "completeBy": "time",
    "authorityAgentId": "uuid",
    "networkId": "uuid",
    "configurationRef": REF,
}
TERMS = {
    "requestId": "uuid",
    "operationId": "uuid",
    "rootGoalRef": GOAL_REF,
    "parentTaskRef": TASK_REF,
    "capabilityRef": CONTRACT_REF,
    "acceptBy": "time",
    "inputDueBy": "time",
    "completeBy": "time",
    "requestUnitRef": UNIT_REF,
    "requestSha256": "digest",
    "inputMode": ("deferred", "inline"),
    "inputRequired": "bool",
}
CANCELLATION = {
    "state": ("none", "requested", "confirmed", "unconfirmed"),
    "updatedAt": "time",
    "reason": (
        "owner_cancelled",
        "requester_cancelled",
        "goal_cancelled",
        "security_restricted",
        "input_missing",
        "deadline_elapsed",
        "content_expired",
        "legacy_cancelled",
    ),
    "childrenStopState": ("none", "confirmed", "unconfirmed"),
}
EXECUTION = {
    "state": ("not_started", "running", "completed", "failed", "stopped", "unknown"),
    "sourceAgentId": "uuid",
    "observedAt": "time",
    "evidenceRefs": [ARTIFACT_REF],
}
BUDGET = {
    "requestLimit": "int",
    "requestsUsed": "int",
    "revisionLimit": "int",
    "revisionsUsed": "int",
}
# Only named numeric limits survive; descriptive policy metadata is excluded.
LIMITS = {
    "goalRequestUnits": "int",
    "goalRevisionUnits": "int",
    "rootOutstandingLimit": "int",
    "pursuedGoalLimit": "int",
    "pendingTaskLimit": "int",
    "runningTaskLimit": "int",
    "decisionWorkerLimit": "int",
    "acceptanceSeconds": "int",
    "inputDeliverySeconds": "int",
    "completionSeconds": "int",
    "approvalSeconds": "int",
    "additionalExecutionAttempts": "int",
    "candidateProviderLimit": "int",
    "transportRetries": "int",
    "retryBaseSeconds": "int",
    "retryCapSeconds": "int",
    "delegationDepth": "int",
    "methodDepth": "int",
    "expandedPlanSteps": "int",
    "plannerSeconds": "int",
    "customCheckSeconds": "int",
    "workerLaunchSeconds": "int",
    "cooperativeStopSeconds": "int",
    "decisionWorkerCpu": "int",
    "decisionWorkerMemoryMiB": "int",
    "decisionWorkerProcesses": "int",
    "accessTokenSeconds": "int",
    "proofMaxAgeSeconds": "int",
    "clockLeewaySeconds": "int",
    "replayRetentionSeconds": "int",
    "jwksMaxAgeSeconds": "int",
    "jwksRefreshSeconds": "int",
    "membershipPollSeconds": "int",
    "controlJsonBytes": "int",
    "metadataBytes": "int",
    "schemaBytes": "int",
    "eventBytes": "int",
    "jsonDepth": "int",
    "principalCallsPerSecond": "int",
    "principalBurst": "int",
    "serviceCallsPerSecond": "int",
    "serviceBurst": "int",
    "controlOperationReserve": "int",
    "priorityDefault": "int",
    "priorityCeiling": "int",
    "priorityAgeSeconds": "int",
}
SATISFACTION = {
    "state": ("satisfied", "unsatisfied", "unknown"),
    "checkRef": REF,
    "checkedAt": "time",
    "evidenceRefs": [ARTIFACT_REF],
}
GOAL = {
    "goalRef": GOAL_REF,
    "ownerId": "uuid",
    "goalTypeRef": REF,
    "kind": ("finite", "standing"),
    "revision": "int",
    "updatedAt": "time",
    "deadline": "time",
    "lifecycle": ("active", "blocked", "suspended", "achieved", "failed", "cancelled", "expired"),
    "satisfaction": SATISFACTION,
    "workBudget": BUDGET,
    "priority": "int",
    "currentPlanRef": {"agentId": "uuid", "planId": "uuid", "revision": "int"},
    "satisfactionCheckRefs": [REF],
    "terminalFailureCheckRefs": [REF],
    "nextReassessmentAt": "time",
}
TASK = {
    "taskRef": TASK_REF,
    "requesterAgentId": "uuid",
    "revision": "int",
    "updatedAt": "time",
    "acceptedTerms": TERMS,
    "lifecycle": ("open", "completed", "failed", "cancelled", "expired"),
    "progress": ("waiting", "ready", "running", "recovering"),
    "waitReasons": [
        (
            "input_missing",
            "approval_required",
            "capacity",
            "dependency",
            "authority_unavailable",
            "budget_unavailable",
            "security_suspension",
        )
    ],
    "readyAt": "time",
    "executionObservation": EXECUTION,
    "cancellation": CANCELLATION,
    "resultRef": ARTIFACT_REF,
}
API_RECEIPT = {
    "receiptId": "uuid",
    "commandId": "uuid",
    "bodySha256": "digest",
    "recordedAt": "time",
    "state": ("recorded",),
    "statusPath": "identity",
}
EVENT_RECEIPT = {
    "receiptId": "uuid",
    "eventRef": {"sourceId": "identity", "eventId": "identity"},
    "typeRef": {"name": "identity", "version": "identity"},
    "bodySha256": "digest",
    "receivedAt": "time",
    "receiptSequence": "int",
    "processingState": ("pending", "processed", "ignored"),
    "createdRequestIds": ["uuid"],
    "affectedGoalIds": ["uuid"],
}
RECEIPT = {**API_RECEIPT, **EVENT_RECEIPT}
ACTION_RECEIPT = {
    "receiptId": "uuid",
    "agentId": "uuid",
    "actionId": "uuid",
    "observedAt": "time",
    "outcome": ("succeeded", "failed", "unknown"),
    "effectState": ("confirmed_applied", "confirmed_not_applied", "unknown"),
    "evidenceRefs": [ARTIFACT_REF],
    "resultRef": ARTIFACT_REF,
}
APPROVAL_BINDING = {
    "ownerId": "uuid",
    "agentId": "uuid",
    "actionId": "uuid",
    "context": CONTEXT,
    "recipientRef": "identity",
    "operationKind": "identity",
    "parametersSha256": "digest",
    "dataSha256": "digest",
    "policyRef": REF,
    "authorityEndsAt": "time",
}
APPROVAL = {
    "approvalId": "uuid",
    "binding": APPROVAL_BINDING,
    "state": ("pending", "granted", "consumed", "revoked", "expired"),
    "revision": "int",
    "createdAt": "time",
    "updatedAt": "time",
    "grantedAt": "time",
    "grantedByPrincipalId": "uuid",
    "expiresAt": "time",
    "consumedAt": "time",
    "actionIntentId": "uuid",
    "revokedAt": "time",
}
ACTIVATION = {
    "activationId": "uuid",
    "agentId": "uuid",
    "ownerId": "uuid",
    "kind": (
        "policy",
        "planning_method",
        "custom_handler",
        "limits",
        "renewal_policy",
        "goal_type",
    ),
    "definitionRef": REF,
    "revision": "int",
    "state": ("active", "superseded", "revoked"),
    "activatedByPrincipalId": "uuid",
    "activatedAt": "time",
    "changedAt": "time",
}
ALLOCATION_BINDING = {
    "networkId": "uuid",
    "rootGoalRef": GOAL_REF,
    "requesterAgentId": "uuid",
    "recipientAgentId": "uuid",
    "requestId": "uuid",
    "operationId": "uuid",
    "scope": ("goal_plan", "accepted_task"),
    "parentTaskRef": TASK_REF,
    "capabilityRef": CONTRACT_REF,
    "intentSha256": "digest",
    "acceptBy": "time",
    "inputDueBy": "time",
    "completeBy": "time",
}
ALLOCATION = {
    "allocationId": "uuid",
    "authorityAgentId": "uuid",
    "binding": ALLOCATION_BINDING,
    "revision": "int",
    "unitsCharged": "int",
    "state": ("issued", "claimed"),
    "issuedAt": "time",
    "expiresAt": "time",
    "claimedAt": "time",
    "claimedByAgentId": "uuid",
    "claimClosedAt": "time",
    "closeReason": ("acceptance_elapsed", "goal_stopped", "request_withdrawn"),
    "acceptanceObservation": {
        "state": ("unknown", "accepted", "declined", "withdrawn", "expired"),
        "reportedByAgentId": "uuid",
        "observedAt": "time",
        "taskRef": TASK_REF,
    },
    "inheritedLimits": LIMITS,
    "depth": "int",
}
WORK_DECISION = {
    "requestId": "uuid",
    "requesterAgentId": "uuid",
    "providerAgentId": "uuid",
    "revision": "int",
    "updatedAt": "time",
    "decision": ("pending", "accepted", "declined", "withdrawn", "expired"),
    "decidedAt": "time",
    "taskRef": TASK_REF,
    "acceptedTerms": TERMS,
    "decline": {
        "code": (
            "busy",
            "contract_unavailable",
            "policy_denied",
            "deadline_elapsed",
            "invalid_request",
        ),
        "retryAfter": "time",
    },
}
SENDER_TRUST = {
    "issuer": "identity",
    "kid": "identity",
    "clientId": "identity",
    "proofThumbprint": "identity",
    "scopes": ["identity"],
}
JOB = {
    "jobId": "uuid",
    "agentId": "uuid",
    "attemptId": "uuid",
    "generation": "int",
    "context": CONTEXT,
    "role": ROLES,
    "handlerRef": REF,
    "launchProfileRef": REF,
    "contractRef": CONTRACT_REF,
    "inputRefs": [ARTIFACT_REF],
    "state": ("prepared", "starting", "running", "stop_requested", "stopped", "yielded", "lost"),
    "createdAt": "time",
    "updatedAt": "time",
    "completeBy": "time",
    "checkpointRef": ARTIFACT_REF,
    "supervisorEvidenceRef": ARTIFACT_REF,
    "decisionSeconds": "number",
}
SESSION = {
    "sessionId": "uuid",
    "agentId": "uuid",
    "jobId": "uuid",
    "generation": "int",
    "context": CONTEXT,
    "role": ROLES,
    "scopes": [("job:input:read", "job:result:write", "job:action:request")],
    "issuedAt": "time",
    "expiresAt": "time",
    "state": ("active", "revoked"),
    "revokedAt": "time",
}
STOP_EVIDENCE = {
    "observationId": "uuid",
    "agentId": "uuid",
    "jobId": "uuid",
    "supervisorId": "uuid",
    "generation": "int",
    "observedAt": "time",
    "state": ("never_started", "stopped", "yielded"),
    "workerInstanceId": "identity",
    "launchClosed": "bool",
    "evidenceRefs": [ARTIFACT_REF],
}
CHECKPOINT = {
    "checkpointId": "uuid",
    "agentId": "uuid",
    "jobId": "uuid",
    "taskRef": TASK_REF,
    "operationId": "uuid",
    "handlerRef": REF,
    "stateRef": ARTIFACT_REF,
    "stateSha256": "digest",
    "createdAt": "time",
    "validation": ("validated", "rejected"),
    "validatorRef": REF,
    "actionReceiptRefs": [ARTIFACT_REF],
}
RECOVERY = {
    "decisionId": "uuid",
    "agentId": "uuid",
    "taskRef": TASK_REF,
    "operationId": "uuid",
    "originalRequestId": "uuid",
    "mode": ("wait_for_evidence", "continue_checkpoint", "request_new_attempt", "settled"),
    "safetyBasis": ("unknown", "reconciled", "repeat_safe_check", "conditional_check"),
    "decidedAt": "time",
    "originalCompleteBy": "time",
    "checkpointRef": ARTIFACT_REF,
    "supervisorEvidenceRef": ARTIFACT_REF,
    "newRequestId": "uuid",
    "newRequestUnitRef": UNIT_REF,
    "newRequestSenderAgentId": "uuid",
    "proposedCompleteBy": "time",
    "evidenceRefs": [ARTIFACT_REF],
    "checkRef": REF,
}
SEARCH = {
    "state": (
        "pending",
        "seeking",
        "unfulfilled",
        "accepted",
        "uncertain",
        "approval_required",
        "withdrawn",
        "expired",
    ),
    "principalId": "uuid",
    "actionId": "uuid",
    "candidateCount": "int",
    "requestCount": "int",
    "triedProviders": ["uuid"],
    "attemptsUsed": "int",
    "startedAt": "time",
    "acceptBy": "time",
    "inputDueBy": "time",
    "completeBy": "time",
    "parentTaskRef": TASK_REF,
    "retryOf": "uuid",
    "retryContract": CONTRACT_REF,
    "retryProvider": "uuid",
    "taskRef": TASK_REF,
    "retryCheck": {
        "requestId": "uuid",
        "contractSha256": "digest",
        "checkRef": REF,
        "safe": "bool",
        "expiresAt": "time",
    },
}
STOP_MESSAGE = {
    "protocolVersion": ("1",),
    "kind": ("task.cancel", "work.withdraw"),
    "messageId": "uuid",
    "sentAt": "time",
    "networkId": "uuid",
    "senderAgentId": "uuid",
    "recipientAgentId": "uuid",
    "payload": {"taskRef": TASK_REF, "requestId": "uuid"},
}
ATTEMPT = {
    "state": (
        "preparing",
        "prepared",
        "uncertain",
        "settled",
        "accepted",
        "declined",
        "expired",
        "withdrawn",
    ),
    "messageSha256": "digest",
    "policyActivationId": "uuid",
    "policyRevision": "int",
    "policyRef": REF,
    "claimId": "uuid",
    "claimedAt": "time",
    "dispatchedAt": "time",
    "attemptCharged": "bool",
    "approvalId": "uuid",
    "terms": TERMS,
    "decision": WORK_DECISION,
    "childState": ("uncertain", "never_accepted", "accepted", "finished"),
    "childTaskRef": TASK_REF,
    "rootReconciled": "bool",
    "childExternalEffectState": ("none", "unknown", "confirmed_applied"),
    "stopMessage": STOP_MESSAGE,
}
GOAL_WORK = {
    "goalRef": GOAL_REF,
    "requestId": "uuid",
    "providerAgentId": "uuid",
    "revision": "int",
    "updatedAt": "time",
    "requestState": ("not_sent", "uncertain", "declined", "withdrawn", "expired", "accepted"),
    "withdrawalState": ("none", "requested", "confirmed", "accepted"),
    "cancellationState": ("none", "requested", "confirmed", "unconfirmed"),
    "cancelRequested": "bool",
    "availability": ("unknown", "available", "unavailable"),
    "taskRef": TASK_REF,
    "taskLifecycle": ("open", "completed", "failed", "cancelled", "expired"),
    "taskProgress": ("waiting", "ready", "running", "recovering"),
    "childrenStopState": ("none", "confirmed", "unconfirmed"),
    "externalEffectState": ("none", "unknown", "confirmed_applied"),
    "resultRef": ARTIFACT_REF,
    "providerRevision": "int",
    "observedAt": "time",
}
RENEWAL = {
    "renewalId": "uuid",
    "goalRef": GOAL_REF,
    "policyRef": REF,
    "intervalIndex": "int",
    "renewedAt": "time",
    **{
        key: {"ceiling": "int", "used": "int"}
        for key in ("requestsBefore", "requestsAfter", "revisionsBefore", "revisionsAfter")
    },
    "targetRequestRemaining": "int",
    "targetRevisionRemaining": "int",
}
CLAIM = {
    "actionId": "uuid",
    "operation": ("configuration.publish", "configuration.backup"),
    "networkId": "uuid",
    "configurationRef": REF,
    "claimId": "uuid",
    "recipientPrincipalId": "uuid",
    "authorityAgentId": "uuid",
    "originalOwnerId": "uuid",
    "originalCollectedAt": "time",
    "originalDeleteBy": "time",
    "deleteBy": "time",
    "state": ("claimed", "pending", "denied"),
    "approvalId": "uuid",
}
DELETION = {
    "reportId": "uuid",
    "artifactRef": ARTIFACT_REF,
    "reportedByAgentId": "uuid",
    "reportedAt": "time",
    "accessBlockedAt": "time",
    "localContent": ("present", "deleting", "deleted", "failed"),
    "backups": ("excluded", "authorised_remaining", "removed", "unknown"),
    "remoteCopies": ("not_sent", "unconfirmed", "reported_deleted"),
}


def project(expression: str, profile: Any, depth: int = 0) -> str:
    """Compile trusted static profiles to typed SQL; never accept user-selected paths."""
    if isinstance(profile, dict):
        fields = []
        for key, child in profile.items():
            fields.extend([f"'{key}'", project(f"({expression}->'{key}')", child, depth + 1)])
        return (
            f"CASE WHEN jsonb_typeof({expression})='object' THEN "
            f"jsonb_strip_nulls(jsonb_build_object({','.join(fields)})) END"
        )
    if isinstance(profile, list):
        alias = f"element_{depth}"
        item = project(f"{alias}.value", profile[0], depth + 1)
        # Identifiers and expressions come only from this frozen catalogue.
        return (
            f"CASE WHEN jsonb_typeof({expression})='array' "  # noqa: S608
            f"AND jsonb_array_length({expression})<=128 "
            f"THEN (SELECT coalesce(jsonb_agg({item} ORDER BY {alias}.ordinality),'[]'::jsonb) "
            f"FROM jsonb_array_elements({expression}) "
            f"WITH ORDINALITY AS {alias}(value,ordinality)) END"
        )
    if isinstance(profile, tuple):
        allowed = ",".join(f"'{value}'" for value in profile)
        return f"CASE WHEN {expression}#>>'{{}}' IN ({allowed}) THEN {expression} END"
    if profile == "uuid":
        return (
            f"CASE WHEN jsonb_typeof({expression})='string' "
            f"THEN to_jsonb(({expression}#>>'{{}}')::uuid) END"
        )
    if profile == "digest":
        return f"CASE WHEN {expression}#>>'{{}}' ~ '^[0-9a-f]{{64}}$' THEN {expression} END"
    if profile == "identity":
        return (
            f"CASE WHEN jsonb_typeof({expression})='string' AND "
            f"octet_length({expression}#>>'{{}}') BETWEEN 1 AND 2048 THEN {expression} END"
        )
    if profile == "time":
        timestamp = (
            r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
            r"([.][0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$"
        )
        return (
            f"CASE WHEN jsonb_typeof({expression})='string' AND "
            f"{expression}#>>'{{}}' ~ '{timestamp}' THEN {expression} END"
        )
    if profile == "bool":
        return f"CASE WHEN jsonb_typeof({expression})='boolean' THEN {expression} END"
    if profile == "int":
        return (
            f"CASE WHEN jsonb_typeof({expression})='number' "
            f"THEN to_jsonb(({expression}#>>'{{}}')::bigint) END"
        )
    if profile == "number":
        return f"CASE WHEN jsonb_typeof({expression})='number' THEN {expression} END"
    if profile == "digest_map":
        return (
            f"CASE WHEN jsonb_typeof({expression})='object' THEN "  # noqa: S608
            "(SELECT CASE WHEN count(*)<=128 AND coalesce(bool_and("
            "item.key ~ '^[0-9a-f]{64}$' AND jsonb_typeof(item.value)='string' AND "
            "item.value#>>'{}' ~ '^[0-9a-f]{64}$'),true) "
            "THEN coalesce(jsonb_object_agg(item.key,item.value),'{}'::jsonb) END "
            f"FROM jsonb_each({expression}) AS item(key,value)) END"
        )
    raise ValueError("unknown_frozen_backup_profile")


# Non-finite PostgreSQL lease sentinels must not reach psycopg's datetime loader.
# They remain explicit strings; a restore cannot reinterpret them as fresh leases.
TIME_COLUMNS = frozenset(
    {
        "seen_at",
        "valid_until",
        "retain_until",
        "recorded_at",
        "observed_at",
        "expires_at",
        "claim_until",
        "due_at",
        "collected_at",
        "history_delete_by",
        "checked_at",
        "created_at",
        "claimed_at",
        "scope_closed_at",
        "authority_ends_at",
        "received_at",
        "accept_ends_at",
        "delete_by",
        "input_delete_by",
        "input_collected_at",
        "ready_at",
        "complete_by",
        "started_at",
        "accept_by",
        "input_due_by",
        "activated_at",
        "due_by",
        "first_collected_at",
        "observing_since",
        "removed_at",
        "redacted_at",
        "original_delete_by",
        "effective_delete_by",
        "withdrawn_at",
        "retention_delete_by",
    }
)
SCALAR_ENUMS = {
    ("plan_runs", "state"): ("planning", "active", "superseded", "obstacle", "interrupted"),
    ("plan_checks", "state"): ("checking", "matched", "unverified"),
    ("decision_jobs", "outcome"): (
        "running",
        "valid",
        "deny",
        "error",
        "unverified",
        "interrupted",
    ),
    ("goal_evaluations", "outcome"): (
        "revised",
        "unchanged",
        "planning_interrupted",
        "goal_stopped",
        "planning_unavailable",
        "revision_allowance_exhausted",
        "planning_in_progress",
        "retained_step_conflict",
        "planning_authority_unavailable",
    ),
    ("retention_health", "state"): (
        "not_checked",
        "healthy",
        "cleanup_pending",
        "cleanup_failed",
        "provenance_quarantined",
        "policy_sync_required",
        "cleanup_approval_required",
    ),
}


def scalar(table: str, column: str) -> str:
    """Classify selected scalar diagnostics and explicit timestamp sentinels."""
    value = f"b.{column}"
    if (table, column) in SCALAR_ENUMS:
        choices = ",".join(f"'{item}'" for item in SCALAR_ENUMS[table, column])
        return f"CASE WHEN {value} IN ({choices}) THEN {value} END AS {column}"
    if column in TIME_COLUMNS:
        return (
            f"CASE WHEN {value} IS NULL THEN NULL WHEN isfinite({value}) "
            f"THEN to_char({value} AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') "
            f"ELSE {value}::text END AS {column}"
        )
    return value


@dataclass(frozen=True)
class ControlTable:
    """Record one classified source and its fixed view columns and row order."""

    name: str
    scalars: str
    order: str
    json_fields: tuple[tuple[str, Any], ...] = ()
    predicate: str = "true"

    @property
    def columns(self) -> tuple[str, ...]:
        """Expose the closed output schema, excluding unclassified base columns."""
        return (*self.scalars.split(","), *(name for name, _ in self.json_fields))

    def view_sql(self) -> str:
        """Build a barrier view exclusively from private immutable identifiers/profiles."""
        values = [scalar(self.name, name) for name in self.scalars.split(",")]
        values.extend(
            f"{project('b.' + name, profile)} AS {name}" for name, profile in self.json_fields
        )
        return (
            f"CREATE OR REPLACE VIEW backup.{self.name} "  # noqa: S608
            "WITH (security_barrier=true) AS "
            f"SELECT {','.join(values)} FROM control.{self.name} b WHERE {self.predicate}"
        )


# All ordinary scalar columns below are classified identity, digest, lifecycle,
# monotonic time or accounting fields. Arbitrary diagnostic strings are omitted.
# JSON columns are never selected directly, even when their present writers
# happen to validate them; the frozen profiles above are the export boundary.
TABLES = (
    ControlTable("instance", "singleton,instance_id,kind,owner_id,network_id", "instance_id"),
    ControlTable(
        "principals",
        "principal_id,issuer,subject,client_id,kind,scopes,enabled,owner_id,agent_id,network_id",
        "principal_id",
    ),
    ControlTable("network_authority", "singleton,administrator_id,service_id", "singleton"),
    ControlTable("storage_usage", "singleton,control_bytes,payload_bytes", "singleton"),
    ControlTable(
        "proof_replay",
        "receiver_id,key_thumbprint,proof_id,seen_at,valid_until,retain_until,logical_bytes",
        "receiver_id,key_thumbprint,proof_id",
        predicate="b.retain_until>statement_timestamp()",
    ),
    ControlTable(
        "commands",
        "principal_id,command_id,body_sha256,result_id,recorded_at,history_delete_by",
        "principal_id,command_id",
    ),
    ControlTable("publication_usage", "principal_id,control_bytes,payload_bytes", "principal_id"),
    ControlTable(
        "memberships",
        "agent_id,principal_id,owner_id,network_id,state,revision,logical_bytes",
        "agent_id",
        (
            (
                "record",
                {
                    "networkId": "uuid",
                    "agentId": "uuid",
                    "ownerId": "uuid",
                    "principalId": "uuid",
                    "state": ("requested", "approved", "suspended", "removed"),
                    "revision": "int",
                    "changedAt": "time",
                    "changedByPrincipalId": "uuid",
                },
            ),
        ),
    ),
    ControlTable(
        "directory_entries",
        "agent_id,revision,logical_bytes",
        "agent_id",
        (
            (
                "record",
                {
                    "networkId": "uuid",
                    "agentId": "uuid",
                    "ownerId": "uuid",
                    "apiBaseUri": "identity",
                    "capabilityRefs": [CONTRACT_REF],
                    "availability": ("available", "draining", "unavailable"),
                    "reportedAt": "time",
                    "receivedAt": "time",
                    "revision": "int",
                },
            ),
        ),
    ),
    ControlTable(
        "capabilities", "agent_id,name,version,sha256,logical_bytes", "agent_id,name,version"
    ),
    ControlTable("storage_pressure", "singleton,used_percent,observed_at", "singleton"),
    ControlTable(
        "event_sources",
        "principal_id,source_id,type_name,type_version",
        "principal_id,source_id,type_name,type_version",
    ),
    ControlTable("delivery_usage", "singleton,inbox,outbox,receipt_sequence", "singleton"),
    ControlTable("delivery_publishers", "principal_id,inbox,outbox", "principal_id"),
    ControlTable("coordinator", "singleton,holder,generation,expires_at", "singleton"),
    ControlTable(
        "inbox",
        "receipt_id,principal_id,channel,source_id,external_id,body_sha256,sequence,state,claim_generation,claim_until,history_delete_by,disposition",
        "receipt_id",
        (("receipt", RECEIPT),),
    ),
    ControlTable(
        "outbox",
        "intent_id,principal_id,body_sha256,state,due_at,claim_generation,claim_until,attempt_generation,collected_at,history_delete_by",
        "intent_id",
        (("receipt", API_RECEIPT),),
    ),
    ControlTable(
        "membership_observations",
        "agent_id,revision,state,blocked,checked_at,active,conflict_revision,logical_bytes",
        "agent_id",
    ),
    ControlTable(
        "identity_revocations", "issuer,kind,reference,recorded_at", "issuer,kind,reference"
    ),
    ControlTable("membership_receivers", "agent_id,control_origin", "agent_id"),
    ControlTable(
        "membership_change_events",
        "event_id,agent_id,revision,body_sha256,state,claim,claim_until,due_at,attempt,recorded_at,history_delete_by",
        "event_id",
        (("receipt", RECEIPT),),
    ),
    ControlTable(
        "membership_events",
        "principal_id,event_id,body_sha256",
        "principal_id,event_id",
        (("receipt", RECEIPT),),
    ),
    ControlTable(
        "membership_publishers", "network_id,principal_id,agent_principal_id", "network_id"
    ),
    ControlTable("definitions", "name,version,sha256,kind,body_id", "name,version"),
    ControlTable("activation_slots", "slot,revision,activation_id", "slot"),
    ControlTable(
        "definition_activations", "activation_id", "activation_id", (("record", ACTIVATION),)
    ),
    ControlTable(
        "broker_actions",
        "action_id,job_id,task_id,operation_id,generation,action_key_sha256,request_sha256,body_sha256,claim_id,claimed_at,state,result_sha256,response_status",
        "action_id",
        (("receipt", ACTION_RECEIPT),),
    ),
    ControlTable(
        "approvals",
        "approval_id,action_id,binding_sha256,policy_activation_id,policy_revision,consumed_claim_id",
        "approval_id",
        (("record", APPROVAL),),
    ),
    ControlTable(
        "goals",
        "goal_id,input_id,scope_closed_at",
        "goal_id",
        (("record", GOAL), ("inherited_limits", LIMITS)),
    ),
    ControlTable(
        "request_allocations",
        "allocation_id,goal_id,requester_id,request_id,binding_sha256,reservation_held,continuation_open",
        "allocation_id",
        (("record", ALLOCATION),),
    ),
    ControlTable(
        "origin_contents",
        "artifact_id,content_sha256,metadata_sha256,revision,control_retention_allowed",
        "artifact_id",
    ),
    ControlTable(
        "disclosure_decisions",
        "disclosure_id,sender_id,recipient_id,action_id,transfer_id,origin_artifact_id,request_sha256,origin_revision,policy_activation_id,policy_revision,approval_id,claim_id,state,revision,created_at,expires_at,authority_ends_at,claimed_at,history_delete_by",
        "disclosure_id",
        (("policy_ref", REF),),
    ),
    ControlTable(
        "disclosure_sends",
        "action_id,scope_id,principal_id,artifact_id,transfer_id,recipient_id,body_sha256,policy_activation_id,policy_revision,approval_id,claim_id,state,outcome,revision,created_at,history_delete_by",
        "action_id",
        (("policy_ref", REF),),
    ),
    ControlTable(
        "disclosure_offers",
        "receipt_id,sender_id,action_id,offer_sha256,expires_at,received_at,history_delete_by",
        "receipt_id",
    ),
    ControlTable(
        "work_searches",
        "goal_id,operation_id,scope_id,artifact_id,name",
        "goal_id,operation_id",
        (("record", SEARCH),),
    ),
    ControlTable(
        "work_attempts",
        "action_id,goal_id,operation_id,provider_id,request_id,created_at,history_delete_by",
        "action_id",
        (("record", ATTEMPT),),
    ),
    ControlTable(
        "work_capacity", "singleton,pending,running,return_reserved,revision", "singleton"
    ),
    ControlTable("work_contracts", "name,version,sha256", "name,version"),
    ControlTable(
        "work_requests",
        "requester_id,request_id,principal_id,request_sha256,message_sha256,disclosure_receipt_id,received_at,accept_ends_at,delete_by,reserved,approval_id,task_id",
        "requester_id,request_id",
        (("sender_trust", SENDER_TRUST), ("terms", TERMS), ("decision", WORK_DECISION)),
    ),
    ControlTable(
        "work_tasks",
        "task_id,requester_id,request_id,input_received,input_sha256,input_delete_by,input_collected_at",
        "task_id",
        (("record", TASK),),
    ),
    ControlTable(
        "worker_jobs",
        "job_id,task_id,holder,coordinator_generation,session_sha256,session_active,result_id,delete_by",
        "job_id",
        (("job", JOB), ("session", SESSION)),
    ),
    ControlTable(
        "worker_evidence", "observation_id", "observation_id", (("record", STOP_EVIDENCE),)
    ),
    ControlTable(
        "task_scheduling",
        "task_id,base_priority,eligible_microseconds,active_microseconds,priority_ceiling,priority_age_seconds,ready_at,observed_at",
        "task_id",
    ),
    ControlTable(
        "worker_history", "job_id,task_id", "job_id", (("job", JOB), ("session", SESSION))
    ),
    ControlTable(
        "worker_checkpoints",
        "checkpoint_id,task_id,job_id,input_sha256,ledger_sha256,profile_sha256,delete_by,consumed,source_ids",
        "checkpoint_id",
        (("record", CHECKPOINT),),
    ),
    ControlTable(
        "recovery_decisions",
        "decision_id,task_id,created_at",
        "decision_id",
        (("record", RECOVERY),),
    ),
    ControlTable(
        "action_reconciliations",
        "action_id,request_sha256",
        "action_id",
        (("receipt", ACTION_RECEIPT),),
    ),
    ControlTable("task_limits", "task_id", "task_id", (("inherited", LIMITS),)),
    ControlTable(
        "work_withdrawals", "requester_id,request_id,withdrawn_at", "requester_id,request_id"
    ),
    ControlTable(
        "decision_jobs",
        "job_id,holder,session_sha256,occupied,outcome",
        "job_id",
        (("job", JOB), ("session", SESSION)),
    ),
    ControlTable(
        "plan_runs",
        "attempt_id,goal_id,holder,state,plan_id,revision,complete_by,evaluation_id,created_at",
        "attempt_id",
        (("method_refs", [REF]), ("condition_inputs", "digest_map")),
    ),
    ControlTable(
        "plan_checks",
        "attempt_id,step_id,invocation_id,input_sha256,state",
        "attempt_id,step_id",
        (("check_invocations", ["uuid"]),),
    ),
    ControlTable(
        "plan_steps",
        "attempt_id,step_id,operation_id,artifact_id,started_at,accept_by,input_due_by,complete_by,released",
        "attempt_id,step_id",
    ),
    ControlTable("goal_watches", "goal_id,interval_seconds,due_at", "goal_id"),
    ControlTable(
        "goal_event_sources",
        "goal_id,principal_id,source_id,type_name,type_version",
        "goal_id,principal_id,source_id,type_name,type_version",
    ),
    ControlTable(
        "goal_evaluations",
        "evaluation_id,goal_id,holder,state,claim_until,created_at,outcome",
        "evaluation_id",
    ),
    ControlTable("goal_events", "receipt_id,goal_id,evaluation_id", "receipt_id,goal_id"),
    ControlTable(
        "goal_check_runs",
        "evaluation_id,goal_id,holder,goal_revision,input_sha256,complete_by,valid_until,state,checked_at,created_at",
        "evaluation_id",
        (
            ("checks", [{"reference": REF, "purpose": ("satisfaction", "failure")}]),
            ("invocations", ["uuid"]),
            ("evidence_refs", [ARTIFACT_REF]),
            ("outcomes", [("matched", "not_matched", "error")]),
        ),
    ),
    ControlTable(
        "goal_work",
        "action_id,provider_revision,provider_sha256",
        "action_id",
        (
            ("record", GOAL_WORK),
            ("withdraw_message", STOP_MESSAGE),
            ("cancel_message", STOP_MESSAGE),
        ),
    ),
    ControlTable(
        "goal_renewal_policies",
        "goal_id,activated_at,interval_floor",
        "goal_id",
        (("policy_ref", REF),),
    ),
    ControlTable(
        "goal_renewals",
        "renewal_id,goal_id,policy_digest,interval_index",
        "renewal_id",
        (("record", RENEWAL),),
    ),
    ControlTable(
        "observations",
        "observation_id,bucket,binding_sha256,source_rank,retention_delete_by",
        "observation_id",
    ),
    ControlTable(
        "artifacts",
        "artifact_id,token,size_bytes,content_sha256,binding_sha256,state,due_by,delete_by,reserved_bytes",
        "artifact_id",
    ),
    ControlTable("artifact_streams", "stream_id,due_by", "stream_id"),
    ControlTable("result_validations", "validation_id,binding_sha256", "validation_id"),
    ControlTable("selection_cursors", "capability,last_provider", "capability"),
    ControlTable("performance_samples", "sample_id,lineage,binding_sha256,delete_by", "sample_id"),
    ControlTable(
        "retained_contents",
        "content_id,content_class,collected_at,delete_by,source_ids,metadata_sha256",
        "content_id",
    ),
    ControlTable("retention_quarantine", "kind,record_key,recorded_at", "kind,record_key"),
    ControlTable(
        "retention_bindings",
        "kind,record_key,content_ids,delete_by,first_collected_at,content_role",
        "kind,record_key",
    ),
    ControlTable(
        "retention_policy",
        "singleton,input_seconds,result_seconds,knowledge_seconds,history_seconds,configuration_seconds",
        "singleton",
    ),
    ControlTable(
        "deletion_reports", "report_id,artifact_id,attempts", "report_id", (("record", DELETION),)
    ),
    ControlTable(
        "retention_health",
        "singleton,checked_at,observing_since,state,cleaned,failures,quarantined,pending,pending_truncated,cursor_kind,cursor_key",
        "singleton",
    ),
    ControlTable("worker_result_retention", "task_id,created_at,delete_by,source_ids", "task_id"),
    ControlTable(
        "retention_removals",
        "kind,record_key,delete_by,removed_at,payload_bytes_reclaimed",
        "kind,record_key",
    ),
    ControlTable(
        "delivery_tombstones",
        "delivery_id,message_kind,body_sha256,network_id,sender_id,recipient_id,message_id,target_request_id,target_task_agent_id,target_task_id,redacted_at",
        "delivery_id",
    ),
    ControlTable(
        "configuration_retention",
        "body_id,collected_at,original_delete_by,effective_delete_by",
        "body_id",
    ),
    ControlTable(
        "configuration_claims",
        "claim_id,recipient_principal_id,action_id,body_id,request_sha256,policy_activation_id,policy_revision,approval_id,authority_ends_at,created_at,history_delete_by",
        "claim_id",
        (("policy_ref", REF), ("record", CLAIM)),
    ),
)

# These omitted columns contain raw/private values, unrestricted diagnostics or
# redundant opaque process labels. They are classified exclusions, not omissions
# inferred from whichever columns happen to exist when a backup runs.
EXCLUDED_COLUMNS = {
    "event_sources": ("payload_schema",),
    "membership_observations": ("reason_code",),
    "identity_revocations": ("reason_code",),
    "task_scheduling": ("observer",),
    "decision_jobs": ("worker_instance",),
    "plan_runs": ("reason",),
    "observations": ("record",),
    "performance_samples": ("record",),
    "retention_quarantine": ("reason",),
}
SOURCE_COLUMNS = {
    table.name: tuple(sorted((*table.columns, *EXCLUDED_COLUMNS.get(table.name, ()))))
    for table in TABLES
}
