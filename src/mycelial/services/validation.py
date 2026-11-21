"""Journal pinned requester checks through installed, credential-free decision workers.

Only an installed adapter can pin results and attest provider execution/stopping.
HTTP offers inspection only. This boundary grants no work, disclosure or retry
permission; dependency consumers must recheck it in their authority transaction.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import bounded_model, definition_reference
from mycelial.schema_validation import validate_instance, validate_schemas
from mycelial.services.contracts import validate_record
from mycelial.services.decisions import DecisionStore
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.origins import OriginStore
from mycelial.services.pagination import PageQuery
from mycelial.services.planning import StepEvidence
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    publish_records,
    require_record,
)
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_value
from mycelial.validation import assess_validation

METADATA_BYTES = 65536


class ValidationStore:
    """Keep immutable bindings and at most two attempts under the common authority lock."""

    def __init__(self, store: ControlStore, decisions: DecisionStore | None = None) -> None:
        """Default inspection-only; execution needs an installed live-context authority."""
        self.store, self.decisions = store, decisions
        self.goals, self.origins = GoalStore(store), OriginStore(store)

    def _load(
        self, connection: Connection, identifier: UUID, *, finishing: bool = False
    ) -> dict[str, Any]:
        row = connection.execute(
            text("SELECT record FROM payload.result_validations WHERE validation_id=:id"),
            {"id": identifier},
        ).scalar_one_or_none()
        if row is None:
            retained_identity = connection.execute(
                text("SELECT 1 FROM control.result_validations WHERE validation_id=:id"),
                {"id": identifier},
            ).scalar_one_or_none()
            if retained_identity is not None:
                raise ServiceFault("content_expired", 410)
            raise ServiceFault("not_found", 404)
        validate_record("RequesterValidationRecord", row)
        if row["agentId"] != self.store.settings.instance_id:
            raise ServiceFault("validation_unavailable")
        expected = connection.execute(
            text("SELECT binding_sha256 FROM control.result_validations WHERE validation_id=:id"),
            {"id": identifier},
        ).scalar_one()
        if (
            row["bindingSha256"] != expected
            or hashlib.sha256(rfc8785.dumps(row["binding"])).hexdigest() != expected
        ):
            raise ServiceFault("validation_unavailable")
        if not finishing:
            require_record(self.store, connection, "validation", str(identifier))
            binding = row["binding"]
            effective = min(
                datetime.fromisoformat(binding["evidenceDeleteBy"]),
                *(
                    RetentionLedger(self.store).bound(connection, UUID(ref["artifactId"]))
                    for ref in (binding["result"], *binding["evidence"])
                ),
            )
            if datetime.now(UTC) >= effective:
                raise ServiceFault("content_expired", 410)
        return dict(row)

    def _save(self, connection: Connection, record: dict[str, Any]) -> None:
        validate_record("RequesterValidationRecord", record)
        encoded = rfc8785.dumps(record)
        if len(encoded) > METADATA_BYTES:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE payload.result_validations SET record=CAST(:body AS jsonb) "
                "WHERE validation_id=:id"
            ),
            {"id": UUID(record["validationId"]), "body": encoded.decode()},
        )

    def _content(self, connection: Connection, reference: dict[str, Any]) -> Any:
        retained = self.origins.load(connection, UUID(reference["artifactId"]))
        if (
            reference["ownerAgentId"] != self.store.settings.instance_id
            or retained.origin_ref["sha256"] != reference["sha256"]
            or not retained.control_retention_allowed
        ):
            raise ServiceFault("validation_evidence_changed", 409)
        return decode_value(retained.data, max_bytes=METADATA_BYTES)

    def _evidence(self, connection: Connection, binding: dict[str, Any]) -> tuple[Any, list[Any]]:
        now = datetime.now(UTC)
        if now >= min(
            datetime.fromisoformat(binding[key]) for key in ("authorityEndsAt", "evidenceDeleteBy")
        ):
            raise ServiceFault("validation_expired", 409)
        return self._content(connection, binding["result"]), [
            self._content(connection, ref) for ref in binding["evidence"]
        ]

    def pin(
        self,
        identity: AuthenticatedIdentity,
        identifier: UUID,
        *,
        context: dict[str, Any],
        task_ref: dict[str, str],
        contract_ref: dict[str, str],
        output_schema: dict[str, Any],
        criteria: dict[str, Any],
        validator_ref: dict[str, str] | None,
        result: UUID,
        evidence: tuple[UUID, ...] = (),
        authority_ends_at: datetime,
        execution_completed: bool,
        settled: bool,
    ) -> dict[str, Any]:
        """Reserve exact validation metadata after source checks and before owning SQL."""
        try:
            args: dict[str, Any] = dict(
                context=context,
                task_ref=task_ref,
                contract_ref=contract_ref,
                output_schema=output_schema,
                criteria=criteria,
                validator_ref=validator_ref,
                result=result,
                evidence=evidence,
                authority_ends_at=authority_ends_at,
                execution_completed=execution_completed,
                settled=settled,
            )
            with self.store.pools.ordinary.begin() as connection:
                self.goals._owner(connection, identity)
                self.store.authorize(
                    connection, identity.principal_id, "owner:policy:manage", identity.receiver_id
                )
                self.store.authorize(
                    connection, identity.principal_id, "owner:artifact:manage", identity.receiver_id
                )
            publish_records(self.store, (RecordAdmission("validation", str(identifier), "0" * 64),))
            proposed = self._pin(identity, identifier, _preparing=True, **args)
            if not isinstance(proposed, RecordAdmission):
                return proposed

            def authorize(connection: Connection) -> None:
                self.goals._owner(connection, identity)
                self.store.authorize(
                    connection, identity.principal_id, "owner:policy:manage", identity.receiver_id
                )
                self.store.authorize(
                    connection, identity.principal_id, "owner:artifact:manage", identity.receiver_id
                )
                self._evidence(connection, proposed.source_bindings)

            prepare_records(self.store, (proposed,), authorize)
            actual = self._pin(identity, identifier, **args)
            if isinstance(actual, RecordAdmission):
                raise ServiceFault("journal_capture_pending")
            publish_records(self.store, (proposed,))
            with self.store.pools.ordinary.begin() as connection:
                self.goals._owner(connection, identity)
                return self._load(connection, identifier)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _pin(
        self,
        identity: AuthenticatedIdentity,
        identifier: UUID,
        *,
        context: dict[str, Any],
        task_ref: dict[str, str],
        contract_ref: dict[str, str],
        output_schema: dict[str, Any],
        criteria: dict[str, Any],
        validator_ref: dict[str, str] | None,
        result: UUID,
        evidence: tuple[UUID, ...] = (),
        authority_ends_at: datetime,
        execution_completed: bool,
        settled: bool,
        _preparing: bool = False,
    ) -> dict[str, Any] | RecordAdmission:
        """Pin an owner-approved installed check before wiring dependent work.

        The adapter must obtain the exact output schema from its approved contract
        and establish result provenance/retention using OriginStore. Local checks
        receive only these bounded JSON values. Changing any pin needs a new ID;
        a dependency keeps the original binding digest, so revalidation cannot
        silently replace it. No peer or owner HTTP body calls this method.
        """
        if (
            identifier.version != 4
            or authority_ends_at.tzinfo is None
            or type(execution_completed) is not bool
            or type(settled) is not bool
            or len(evidence) > 16
            or len(set(evidence)) != len(evidence)
        ):
            raise ServiceFault("invalid_request", 400)
        validate_record("ExecutionContext", context)
        validate_record("TaskRef", task_ref)
        validate_record("ContractRef", contract_ref)
        if contract_ref["providerAgentId"] != task_ref["agentId"]:
            raise ServiceFault("validation_contract_mismatch", 409)
        validate_schemas([output_schema])
        criteria = bounded_model(criteria)
        criteria_ref = definition_reference(criteria)
        validate_record("DefinitionRef", criteria_ref)
        if validator_ref is not None:
            validate_record("DefinitionRef", validator_ref)
        with self.store.pools.ordinary.begin() as connection:
            self.goals._owner(connection, identity)
            self.store.authorize(
                connection, identity.principal_id, "owner:policy:manage", identity.receiver_id
            )
            self.store.authorize(
                connection, identity.principal_id, "owner:artifact:manage", identity.receiver_id
            )
            contents = [self.origins.load(connection, item) for item in (result, *evidence)]
            references = [
                dict(
                    ownerAgentId=self.store.settings.instance_id,
                    artifactId=str(item.artifact_id),
                    sha256=item.origin_ref["sha256"],
                )
                for item in contents
            ]
            binding: dict[str, Any] = dict(
                context=context,
                taskRef=task_ref,
                contractRef=contract_ref,
                outputSchema=output_schema,
                criteria=criteria,
                criteriaRef=criteria_ref,
                validatorRef=validator_ref,
                result=references[0],
                evidence=references[1:],
                authorityEndsAt=timestamp(authority_ends_at),
                evidenceDeleteBy=timestamp(
                    min(datetime.fromisoformat(item.retention["deleteBy"]) for item in contents)
                ),
                executionCompleted=execution_completed,
                settled=settled,
            )
            # Canonical snapshot prevents later mutation of caller-owned dictionaries.
            binding = bounded_model(binding)
            self._evidence(connection, binding)
            digest = hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
            previous = connection.execute(
                text(
                    "SELECT binding_sha256 FROM control.result_validations WHERE validation_id=:id"
                ),
                {"id": identifier},
            ).scalar_one_or_none()
            if previous is not None:
                if previous != digest:
                    raise ServiceFault("validation_binding_conflict", 409)
                return self._load(connection, identifier)
            record: dict[str, Any] = dict(
                validationId=str(identifier),
                agentId=self.store.settings.instance_id,
                bindingSha256=digest,
                binding=binding,
                attempts=[],
            )
            validate_record("RequesterValidationRecord", record)
            if len(rfc8785.dumps(record)) > METADATA_BYTES - 4096:
                raise ServiceFault("payload_too_large", 413)
            admission = RecordAdmission(
                "validation",
                str(identifier),
                digest,
                maximum_bytes=METADATA_BYTES,
                source_bounds=(datetime.fromisoformat(binding["evidenceDeleteBy"]),),
                source_bindings=binding,
            )
            if _preparing:
                return admission
            complete_record(
                self.store,
                connection,
                "validation",
                str(identifier),
                rfc8785.dumps(record),
                binding,
                until=datetime.fromisoformat(binding["evidenceDeleteBy"]),
                binding=digest,
            )
            bind_quota_owner(connection, uuid5(identifier, "result-validation"), digest)
            charge(connection, METADATA_BYTES + 1024, 0)
            connection.execute(
                text("INSERT INTO control.result_validations VALUES (:id,:sha)"),
                {"id": identifier, "sha": digest},
            )
            connection.execute(
                text("INSERT INTO payload.result_validations VALUES (:id,CAST(:body AS jsonb))"),
                {"id": identifier, "body": rfc8785.dumps(record).decode()},
            )
            return record

    def _guard(self, connection: Connection, binding: dict[str, Any]) -> None:
        if self.decisions is None:
            raise ServiceFault("validation_unavailable")
        self.decisions.context_guard(connection, binding["context"])
        self._evidence(connection, binding)
        reference = binding["validatorRef"]
        if reference is not None:
            registration = self.decisions.policy.require_definition(
                connection, "custom_handler", reference
            )
            handler = self.decisions.catalog.decision(reference)
            if registration != handler.registration or registration["role"] != "result_validator":
                raise ServiceFault("invalid_validator", 403)

    def execute(self, identifier: UUID) -> dict[str, Any]:
        """Reserve once before launch; a crash leaves an explicit unverified spent attempt.

        Retry is explicit and permitted only after an execution error with confirmed
        worker stopping. Interrupted/uncertain attempts never gain automatic replay.
        The caller must keep this journal's guard alongside its context guard at
        worker checks; final consumption always rechecks the evidence and activation.
        """
        if self.decisions is None:
            raise ServiceFault("validation_unavailable")
        with self.store.pools.ordinary.begin() as connection:
            self.goals.lock(connection)
            record = self._load(connection, identifier)
            binding, attempts = record["binding"], record["attempts"]
            self._guard(connection, binding)
            if attempts and (len(attempts) >= 2 or not attempts[-1]["retryable"]):
                raise ServiceFault("validation_attempt_limit", 409)
            value, evidence = self._evidence(connection, binding)
            schema_passed = True
            schema_error = False
            try:
                validate_instance(binding["outputSchema"], value)
            except ServiceFault as error:
                schema_error = error.code != "invalid_request"
                schema_passed = False
            invocation = uuid4()
            attempt = dict(
                invocationId=str(invocation),
                startedAt=timestamp(datetime.now(UTC)),
                schemaState="unverified"
                if schema_error
                else ("passed" if schema_passed else "failed"),
                state="unverified",
                reason="interrupted",
                retryable=False,
            )
            attempts.append(attempt)
            self._save(connection, record)
        result = None
        if schema_passed and binding["validatorRef"] is not None:
            try:
                result = self.decisions.execute(
                    invocation,
                    binding["validatorRef"],
                    binding["context"],
                    {"result": value, "criteria": binding["criteria"], "evidence": evidence},
                    min(
                        datetime.fromisoformat(binding[key])
                        for key in ("authorityEndsAt", "evidenceDeleteBy")
                    ),
                    guard=lambda conn: self._guard(conn, binding),
                )
            except ServiceFault:
                # Admission failure is recorded, never converted to a rejection.
                pass
        state, reason, retryable = assess_validation(
            schema_passed, binding["validatorRef"] is not None, result
        )
        if schema_error:
            state, reason, retryable = "unverified", "schema_error", False
        retryable = (
            retryable
            and result is not None
            and result.process is not None
            and result.process.worker_instance is not None
        )
        with self.store.pools.ordinary.begin() as connection:
            self.goals.lock(connection)
            record = self._load(connection, identifier, finishing=True)
            attempt = record["attempts"][-1]
            if attempt["invocationId"] != str(invocation) or attempt.get("finishedAt"):
                raise ServiceFault("validation_attempt_conflict", 409)
            try:
                self._guard(connection, binding)
            except ServiceFault:
                state, reason, retryable = "unverified", "authority_or_evidence_changed", False
            if result is not None and result.state == "valid" and result.output is not None:
                attempt["checkReason"] = result.output["reasonCode"]
            attempt.update(
                state=state,
                reason=reason,
                retryable=retryable,
                finishedAt=timestamp(datetime.now(UTC)),
            )
            self._save(connection, record)
            return record

    def step_evidence(
        self, connection: Connection, identifier: UUID, expected_binding: str
    ) -> StepEvidence | None:
        """Supply planner evidence only for its pinned binding under current authority.

        Installed dependency wiring retains expected_binding before dispatch. A new
        validation ID or more permissive check cannot replace that wiring. Denials
        return no consumable output; they neither retry work nor alter goal lifecycle.
        """
        self.goals.lock(connection)
        try:
            record = self._load(connection, identifier)
            if record["bindingSha256"] != expected_binding:
                return None
            binding = record["binding"]
            self._guard(connection, binding)
            value, _ = self._evidence(connection, binding)
            latest = record["attempts"][-1] if record["attempts"] else {}
            return StepEvidence(
                binding["taskRef"],
                binding["executionCompleted"],
                latest.get("schemaState") == "passed",
                latest.get("state") == "passed",
                binding["settled"],
                value,
                output_ref=binding["result"],
            )
        except ServiceFault:
            return None

    def read(self, identity: AuthenticatedIdentity, identifier: UUID) -> dict[str, Any]:
        """Read safe journal metadata; raw inputs, criteria and exception text stay private."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            record = self._load(connection, identifier)
            return self._view(record)

    @staticmethod
    def _view(record: dict[str, Any]) -> dict[str, Any]:
        """Project only bounded safe metadata, retaining each attempt independently."""
        binding = record["binding"]
        view = {
            key: record[key] for key in ("validationId", "agentId", "bindingSha256", "attempts")
        }
        view.update(
            taskRef=binding["taskRef"],
            contractRef=binding["contractRef"],
            criteriaRef=binding["criteriaRef"],
            validatorRef=binding["validatorRef"],
            result=binding["result"],
            evidence=binding["evidence"],
            executionCompleted=binding["executionCompleted"],
            settled=binding["settled"],
            authorityEndsAt=binding["authorityEndsAt"],
            evidenceDeleteBy=binding["evidenceDeleteBy"],
        )
        validate_record("RequesterValidationView", view)
        return view

    def page(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Page owner-private journals using query-bound stable UUID cursors."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            network = UUID(self.store.settings.network_id)
            kind = "validations:" + self.store.settings.instance_id
            after = query.after(identity.principal_id, network, kind)
            ids = list(
                connection.execute(
                    text(
                        "SELECT validation_id FROM control.result_validations "
                        "WHERE validation_id>:after "
                        "ORDER BY validation_id LIMIT :limit"
                    ),
                    {"after": after, "limit": query.page.limit + 1},
                ).scalars()
            )
            # Read within this transaction; avoid borrowing another pool connection.
            items = []
            for identifier in ids[: query.page.limit]:
                try:
                    items.append(self._view(self._load(connection, identifier)))
                except ServiceFault as error:
                    if error.code not in {
                        "not_found",
                        "content_expired",
                        "source_evidence_missing",
                    }:
                        raise
            result: dict[str, Any] = {"items": items}
            if len(ids) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    ids[query.page.limit - 1], identity.principal_id, network, kind
                )
            return result
