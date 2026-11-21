"""Keep collaborator evidence local and selection independent of authority.

Only installed adapters may record authenticated observations. Neither samples
nor the durable rotation cursor grant membership, disclosure or work permission.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.decisions import DecisionStore
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.history_retention import history_available, pin_history
from mycelial.services.pagination import PageQuery
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    require_record,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge


class PerformanceStore:
    """Observe local outcomes and serialize per-capability candidate rotation."""

    def __init__(self, store: ControlStore) -> None:
        """Bind local samples and cursors to the provisioned observer agent."""
        self.store, self.goals = store, GoalStore(store)

    def rotation(
        self, connection: Connection, capability: str, candidates: tuple[UUID, ...] = ()
    ) -> tuple[UUID | None, tuple[UUID, ...]]:
        """Compare stable IDs even when the previous participant is no longer eligible."""
        if (
            not isinstance(capability, str)
            or not 1 <= len(capability) <= 256
            or "\x00" in capability
            or len(candidates) > 64
            or len(set(candidates)) != len(candidates)
            or any(not isinstance(candidate, UUID) for candidate in candidates)
        ):
            raise ServiceFault("invalid_request", 400)
        self.goals.lock(connection)
        cursor = connection.execute(
            text("SELECT last_provider FROM control.selection_cursors WHERE capability=:name"),
            {"name": capability},
        ).scalar_one_or_none()
        ordered = tuple(sorted(candidates, key=str))
        if cursor is not None:
            ordered = tuple(c for c in ordered if str(c) > str(cursor)) + tuple(
                c for c in ordered if str(c) <= str(cursor)
            )
        return cursor, ordered

    def used(
        self,
        connection: Connection,
        capability: str,
        provider: UUID,
        *,
        expected: UUID | None,
    ) -> None:
        """Advance with the durable attempt; stale concurrent proposals must rediscover.

        The caller's transaction must include its current authority checks and
        immutable work intent. No network I/O belongs inside this transaction.
        """
        cursor, _ = self.rotation(connection, capability, (provider,))
        if cursor != expected:
            raise ServiceFault("selection_changed", 409)
        if cursor is None:
            charge(connection, 1024, 0)
        connection.execute(
            text(
                "INSERT INTO control.selection_cursors VALUES (:name,:provider) "
                "ON CONFLICT (capability) DO UPDATE SET last_provider=EXCLUDED.last_provider"
            ),
            {"name": capability, "provider": provider},
        )

    def prepare(
        self,
        *,
        guard: Callable[[Connection], None],
        contract: dict[str, Any],
        request: UUID,
        provider_state: str,
        attribution: str,
        requested_at: datetime,
        delete_by: datetime,
        task: dict[str, Any] | None = None,
        accepted_at: datetime | None = None,
        settled_at: datetime | None = None,
        validation: UUID | None = None,
        reason_code: str | None = None,
    ) -> RecordAdmission:
        """Plan the actual stable sample lineage outside the caller's owning SQL transaction."""
        try:
            args: dict[str, Any] = dict(
                contract=contract,
                request=request,
                provider_state=provider_state,
                attribution=attribution,
                requested_at=requested_at,
                delete_by=delete_by,
                task=task,
                accepted_at=accepted_at,
                settled_at=settled_at,
                validation=validation,
                reason_code=reason_code,
            )
            with self.store.pools.ordinary.begin() as connection:
                guard(connection)
                item = self._observe(connection, _preparing=True, **args)
            if not isinstance(item, RecordAdmission):
                raise ServiceFault("journal_capture_pending")
            prepare_records(self.store, (item,), guard)
            return item
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def observe(
        self,
        connection: Connection,
        *,
        contract: dict[str, Any],
        request: UUID,
        provider_state: str,
        attribution: str,
        requested_at: datetime,
        delete_by: datetime,
        task: dict[str, Any] | None = None,
        accepted_at: datetime | None = None,
        settled_at: datetime | None = None,
        validation: UUID | None = None,
        reason_code: str | None = None,
    ) -> dict[str, Any]:
        """Write one previously prepared sample in the authenticated caller transaction."""
        try:
            args: dict[str, Any] = dict(
                contract=contract,
                request=request,
                provider_state=provider_state,
                attribution=attribution,
                requested_at=requested_at,
                delete_by=delete_by,
                task=task,
                accepted_at=accepted_at,
                settled_at=settled_at,
                validation=validation,
                reason_code=reason_code,
            )

            actual = self._observe(connection, **args)
            if isinstance(actual, RecordAdmission):
                raise ServiceFault("journal_capture_pending")
            return actual
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _observe(
        self,
        connection: Connection,
        *,
        contract: dict[str, Any],
        request: UUID,
        provider_state: str,
        attribution: str,
        requested_at: datetime,
        delete_by: datetime,
        task: dict[str, Any] | None = None,
        accepted_at: datetime | None = None,
        settled_at: datetime | None = None,
        validation: UUID | None = None,
        reason_code: str | None = None,
        _preparing: bool = False,
    ) -> dict[str, Any] | RecordAdmission:
        """Record installed authenticated observations, never accept peer-supplied scores.

        The caller establishes provenance and current authority in this transaction.
        Only the requester's actual pinned validation journal can assert a checked
        result. Changed observations require a distinct validation lineage; a retry
        of the same observation never extends its first receipt or retention.
        """
        validate_record("ContractRef", contract)
        now = datetime.now(UTC)
        times = (requested_at, delete_by, accepted_at, settled_at)
        if (
            any(t is not None and t.tzinfo is None for t in times)
            or requested_at > now
            or delete_by <= now
            or provider_state
            not in {"declined", "completed", "failed", "cancelled", "expired", "unknown"}
            or attribution not in {"provider", "requester", "policy", "external", "unknown"}
            or (accepted_at is not None and not requested_at <= accepted_at <= now)
            or (settled_at is not None and not (accepted_at or requested_at) <= settled_at <= now)
            or (
                provider_state == "completed"
                and (task is None or accepted_at is None or settled_at is None)
            )
            or (provider_state == "declined" and (task is not None or accepted_at is not None))
        ):
            raise ServiceFault("invalid_request", 400)
        if task is not None:
            validate_record("TaskRef", task)
            if task["agentId"] != contract["providerAgentId"]:
                raise ServiceFault("performance_contract_mismatch", 409)
        self.goals.lock(connection)
        schema, application = "unverified", "unverified"
        validation_attempt = None
        check_reason = None
        if validation is not None:
            from mycelial.services.validation import ValidationStore

            journal = ValidationStore(self.store)._load(connection, validation)
            binding = journal["binding"]
            if binding["taskRef"] != task or binding["contractRef"] != contract:
                raise ServiceFault("performance_validation_mismatch", 409)
            latest = journal["attempts"][-1] if journal["attempts"] else {}
            schema = latest.get("schemaState", "unverified")
            application = latest.get("state", "unverified")
            validation_attempt = latest.get("invocationId")
            check_reason = latest.get("reason")
        # Uncertain transport and requester checks cannot establish provider fault.
        if provider_state == "unknown":
            attribution = "unknown"
        outcome = provider_state
        if provider_state == "completed":
            outcome = (
                "completed_validated"
                if schema == application == "passed"
                else "rejected_result"
                if schema == "failed" or application == "failed"
                else "completed_unverified"
            )
        reason = reason_code or check_reason or outcome
        if reason not in {
            "declined",
            "completed_validated",
            "completed_unverified",
            "rejected_result",
            "failed",
            "cancelled",
            "expired",
            "unknown",
            "busy",
            "contract_unavailable",
            "policy_denied",
            "deadline_elapsed",
            "invalid_request",
            "checked",
            "rejected",
            "schema_invalid",
            "schema_error",
            "no_validator",
            "execution_error",
            "invalid_output",
            "check_unverified",
            "interrupted",
            "authority_or_evidence_changed",
        }:
            raise ServiceFault("invalid_request", 400)
        binding_record: dict[str, Any] = dict(
            observerAgentId=self.store.settings.instance_id,
            contractRef=contract,
            requestId=str(request),
            providerState=provider_state,
            schemaValidation=schema,
            applicationValidation=application,
            outcome=outcome,
            attribution=attribution,
            requestedAt=timestamp(requested_at),
            # Preserve the supplied bound in the fingerprint; retries do not refresh it.
            deleteBy=timestamp(delete_by),
            reasonCode=reason,
        )
        for key, value in (
            ("taskRef", task),
            ("acceptedAt", timestamp(accepted_at) if accepted_at else None),
            ("settledAt", timestamp(settled_at) if settled_at else None),
            ("validationId", str(validation) if validation else None),
            ("validationAttemptId", validation_attempt),
        ):
            if value is not None:
                binding_record[key] = value
        lineage = hashlib.sha256(
            rfc8785.dumps(
                [
                    contract,
                    str(request),
                    task,
                    str(validation) if validation else None,
                    validation_attempt,
                ]
            )
        ).hexdigest()
        fingerprint = hashlib.sha256(rfc8785.dumps(binding_record)).hexdigest()
        existing = (
            connection.execute(
                text("SELECT * FROM control.performance_samples WHERE lineage=:lineage"),
                {"lineage": lineage},
            )
            .mappings()
            .one_or_none()
        )
        if existing is not None:
            if existing["binding_sha256"] != fingerprint:
                raise ServiceFault("performance_conflict", 409)
            if _preparing:
                return RecordAdmission(
                    "performance",
                    str(existing["sample_id"]),
                    fingerprint,
                    maximum_bytes=4096,
                    source_bounds=(delete_by,),
                    source_bindings=binding_record,
                    collected_at=settled_at or requested_at,
                )
            require_record(self.store, connection, "performance", str(existing["sample_id"]))
            previous = existing["record"]
            if previous is None or not history_available(
                connection,
                datetime.fromisoformat(previous.get("settledAt", previous["requestedAt"])),
                pinned=existing["delete_by"],
                local_seconds=self.store.settings.history_retention_seconds,
            ):
                raise ServiceFault("content_expired", 410)
            return dict(existing["record"])
        history_ends = min(
            delete_by,
            pin_history(
                connection,
                settled_at or requested_at,
                self.store.settings.history_retention_seconds,
            ),
        )
        if history_ends <= now:
            raise ServiceFault("content_expired", 410)
        identifier = record_id("performance", self.store.settings.instance_id, lineage)
        admission = RecordAdmission(
            "performance",
            str(identifier),
            fingerprint,
            maximum_bytes=4096,
            source_bounds=(delete_by,),
            source_bindings=binding_record,
            collected_at=settled_at or requested_at,
        )
        if _preparing:
            return admission
        record = dict(binding_record, sampleId=str(identifier), deleteBy=timestamp(history_ends))
        validate_record("PerformanceSample", record)
        if len(rfc8785.dumps(record)) > 4096:
            raise ServiceFault("payload_too_large", 413)
        complete_record(
            self.store,
            connection,
            "performance",
            str(identifier),
            rfc8785.dumps(record),
            binding_record,
            until=history_ends,
            binding=fingerprint,
        )
        bind_quota_owner(connection, uuid5(identifier, "performance-sample"), fingerprint)
        charge(connection, 5120, 0)
        connection.execute(
            text(
                "INSERT INTO control.performance_samples VALUES "
                "(:id,:lineage,:binding,CAST(:record AS jsonb),:delete_by)"
            ),
            dict(
                id=UUID(record["sampleId"]),
                lineage=lineage,
                binding=fingerprint,
                record=rfc8785.dumps(record).decode(),
                delete_by=datetime.fromisoformat(record["deleteBy"]),
            ),
        )
        return record

    def _history_seconds(self, connection: Connection) -> int:
        """Require the current operator ceiling before exposing private outcome history."""
        seconds = connection.execute(
            text("SELECT history_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one_or_none()
        if type(seconds) is not int or seconds < 1:
            raise ServiceFault("retention_unavailable")
        return min(seconds, self.store.settings.history_retention_seconds)

    def page(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Inspect one owner-private bounded page, excluding expired evidence."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            network = UUID(self.store.settings.network_id)
            kind = "performance:" + self.store.settings.instance_id
            after = query.after(identity.principal_id, network, kind)
            history_seconds = self._history_seconds(connection)
            rows = list(
                connection.execute(
                    text(
                        "SELECT * FROM control.performance_samples WHERE sample_id>:after "
                        "AND record IS NOT NULL AND delete_by>now() AND "
                        "COALESCE(record->>'settledAt',record->>'requestedAt')::timestamptz "
                        "+ :history * interval '1 second'>now() "
                        "ORDER BY sample_id LIMIT :limit"
                    ),
                    {
                        "after": after,
                        "limit": query.page.limit + 1,
                        "history": history_seconds,
                    },
                ).mappings()
            )
            items = [dict(row["record"]) for row in rows[: query.page.limit]]
            for record in items:
                require_record(self.store, connection, "performance", record["sampleId"])
                validate_record("PerformanceSample", record)
                if record["observerAgentId"] != self.store.settings.instance_id:
                    raise ServiceFault("performance_unavailable")
            sample_count = connection.execute(
                text(
                    "SELECT count(*) FROM control.performance_samples "
                    "WHERE record IS NOT NULL AND delete_by>now() AND "
                    "COALESCE(record->>'settledAt',record->>'requestedAt')::timestamptz "
                    "+ :history * interval '1 second'>now()"
                ),
                {"history": history_seconds},
            ).scalar_one()
            result: dict[str, Any] = {
                "items": items,
                "sampleCount": sample_count,
                "censored": sample_count > len(items),
            }
            if len(rows) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    rows[query.page.limit - 1]["sample_id"], identity.principal_id, network, kind
                )
            return result

    def rank(
        self,
        decisions: DecisionStore,
        invocation: UUID,
        reference: dict[str, str],
        context: dict[str, Any],
        contracts: tuple[dict[str, Any], ...],
        complete_by: datetime,
        *,
        guard: Callable[[Connection], None],
    ) -> tuple[UUID, ...]:
        """Rank at most three currently eligible candidates using permitted local evidence.

        This installed seam returns a proposal only. The caller filters all current
        eligibility and permitted evidence before invocation and rechecks policy,
        membership, disclosure, retry safety and remaining limits at dispatch.
        The ranker receives no credentials, raw values or authority callback.
        """
        if decisions.store is not self.store or not 1 <= len(contracts) <= 3:
            raise ServiceFault("invalid_request", 400)
        for contract in contracts:
            validate_record("ContractRef", contract)
        candidates = tuple(UUID(c["providerAgentId"]) for c in contracts)
        if len(set(candidates)) != len(candidates):
            raise ServiceFault("invalid_request", 400)
        with self.store.pools.ordinary.begin() as connection:
            self.goals.lock(connection)
            guard(connection)
            registration = decisions.policy.require_definition(
                connection, "custom_handler", reference
            )
            if registration["role"] != "ranker":
                raise ServiceFault("invalid_ranker", 403)
            samples = []
            history_seconds = self._history_seconds(connection)
            for contract in contracts:
                rows = list(
                    connection.execute(
                        text(
                            "SELECT record,count(*) OVER() AS total "
                            "FROM control.performance_samples "
                            "WHERE record->'contractRef'=CAST(:contract AS jsonb) "
                            "AND record IS NOT NULL AND delete_by>now() AND "
                            "COALESCE(record->>'settledAt',record->>'requestedAt')::timestamptz "
                            "+ :history * interval '1 second'>now() "
                            "ORDER BY sample_id LIMIT 16"
                        ),
                        {
                            "contract": rfc8785.dumps(contract).decode(),
                            "history": history_seconds,
                        },
                    ).mappings()
                )
                for row in rows:
                    require_record(self.store, connection, "performance", row["record"]["sampleId"])
                samples.append(
                    dict(
                        contractRef=contract,
                        sampleCount=rows[0]["total"] if rows else 0,
                        censored=bool(rows and rows[0]["total"] > 16),
                        outcomes=[
                            {
                                key: row["record"][key]
                                for key in (
                                    "providerState",
                                    "schemaValidation",
                                    "applicationValidation",
                                    "outcome",
                                    "attribution",
                                )
                            }
                            for row in rows
                        ],
                    )
                )
        result = decisions.execute(
            invocation,
            reference,
            context,
            {"candidateIds": [str(c) for c in candidates], "localEvidence": samples},
            complete_by,
            guard=guard,
        )
        if result.state != "valid" or result.output is None:
            raise ServiceFault("ranker_unavailable", 409)
        ordered = tuple(UUID(value) for value in result.output["orderedCandidates"])
        if len(ordered) != len(candidates) or set(ordered) != set(candidates):
            raise ServiceFault("ranker_unavailable", 409)
        return ordered
