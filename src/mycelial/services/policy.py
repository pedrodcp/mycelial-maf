"""Serialise owner definition activation with fresh transaction-local policy checks.

Control stores only safe references and activation lifecycle. Arbitrary rule
literals, schemas and configuration bodies live in payload storage. Missing bodies
on restore are unavailable authority, even when an activation reference survived.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.limits import LOCAL_FIELDS, effective_limits, reference_limits, validate_limits
from mycelial.policy import (
    DEFAULT_REGISTRY,
    PolicyDecision,
    PolicyRegistry,
    bounded_model,
    definition_reference,
    evaluate_policy,
    validate_policy,
    verify_definition,
)
from mycelial.schema_validation import validate_schemas
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.configuration_retention import ConfigurationRetention
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.goal_client import strict_integers
from mycelial.services.known_values import KnownValues
from mycelial.services.locked_reads import lock_storage, read_locked, read_locked_value
from mycelial.services.pagination import PageQuery
from mycelial.services.policy_client import definition_path
from mycelial.services.recovery_accounting_changes import AccountingCapture
from mycelial.services.recovery_authority import PreparedAuthorityChange
from mycelial.services.recovery_journal import PolicySlot
from mycelial.services.recovery_policy import (
    PolicyActivationCapture,
    activation_slot,
    require_policy_publication,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body


@dataclass(frozen=True)
class PolicySnapshot:
    """Bind a decision to one current policy revision; this is not an execution grant."""

    activation_id: UUID
    revision: int
    sha256: str
    decision: PolicyDecision


class PolicyStore:
    """Provide owner CRUD and installed transaction-local enforcement integration."""

    def __init__(self, store: ControlStore, registry: PolicyRegistry = DEFAULT_REGISTRY) -> None:
        """Use a trusted installed registry; no request can supply or widen it."""
        self.store, self.registry = store, registry
        # Definitions are immutable, and this store has one agent, owner and registry.
        self._known = KnownValues(512)
        self.agent = UUID(store.settings.instance_id)
        self.base = f"/v1/owner/agents/{self.agent}/"

    def _lock_authority(self, connection: Connection) -> None:
        """Apply the shared schema/clock/storage guard after any coordinator fence."""
        require_schema(connection, runtime=True, clock=True)
        lock_storage(connection)

    def _target(self, suffix: str) -> CommandTarget:
        return CommandTarget("POST", self.base + suffix, "owner:policy:manage", self.agent, {})

    def _validate(
        self, registration: dict[str, Any], *, check_schemas: bool = True
    ) -> dict[str, str]:
        if registration.get("kind") == "renewal_policy" and isinstance(
            registration.get("body"), dict
        ):
            strict_integers(
                registration["body"],
                ("intervalSeconds", "targetRequestRemaining", "targetRevisionRemaining"),
            )
        registration = bounded_model(registration)
        validate_record("DefinitionRegistration", registration)
        kind, body = registration["kind"], registration["body"]
        if kind == "policy":
            validate_policy(body, self.registry)
        if kind == "planning_method":
            from mycelial.planning import validate_graph

            if type(body["preference"]) is not int:
                raise ServiceFault("invalid_request", 400)
            validate_graph(body["steps"])
        if kind == "limits":
            validate_limits(body)
        if kind == "capability":
            from mycelial.capabilities import CapabilityDefinition

            if body["providerAgentId"] != str(self.agent):
                raise ServiceFault("forbidden", 403)
            if check_schemas:
                CapabilityDefinition.from_body(rfc8785.dumps(body))
        for name in ("ownerId", "agentId"):
            expected = self.store.settings.owner_id if name == "ownerId" else str(self.agent)
            if name in body and body[name] != expected:
                raise ServiceFault("forbidden", 403)
        reference = definition_reference(body)
        if any(not 1 <= len(reference[key]) <= 256 for key in ("name", "version")):
            raise ServiceFault("invalid_request", 400)
        self_ref = body.get("definitionRef", body.get("handlerRef"))
        if self_ref is not None and self_ref != reference:
            raise ServiceFault("invalid_request", 400)
        schemas = [body[key] for key in ("inputSchema", "outputSchema") if key in body]
        if schemas and check_schemas:
            validate_schemas(schemas)
        return reference

    def _validate_stored(self, registration: dict[str, Any], *, check_schemas: bool = True) -> None:
        """Check the form of an immutable stored definition; equal bytes need it once."""
        digest = KnownValues.digest(("form", registration, check_schemas))
        if not self._known.known(digest):
            self._validate(registration, check_schemas=check_schemas)
            self._known.remember(digest)

    def register(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Register immutable content without activation, preserving exact retry identity."""
        registration = decode_body(content)
        reference = self._validate(registration)
        encoded = rfc8785.dumps(registration)
        from mycelial.services.recovery_first_bound import FirstBoundCapture, digest, record_id

        capture = FirstBoundCapture(self.store)
        key = [reference["name"], reference["version"]]
        body_id = record_id("configuration_body", str(self.agent), key)
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._lock_authority(connection)
                self.store.authorize(
                    connection, identity.principal_id, "owner:policy:manage", self.agent
                )
                self.store.assert_identity_current(connection, identity)
                prior_id = connection.execute(
                    text(
                        "SELECT body_id FROM control.definitions "
                        "WHERE name=:name AND version=:version"
                    ),
                    reference,
                ).scalar_one_or_none()
                if prior_id is not None:
                    body_id = prior_id
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

        def preflight(connection: Connection) -> bool:
            self.store.authorize(
                connection, identity.principal_id, "owner:policy:manage", self.agent
            )
            self.store.assert_identity_current(connection, identity)
            self.store.check_clock(connection)
            retention = ConfigurationRetention(self.store)
            retention.seconds(connection)
            row = (
                connection.execute(
                    text(
                        "SELECT body_id,sha256,kind FROM control.definitions WHERE "
                        "name=:name AND version=:version"
                    ),
                    reference,
                )
                .mappings()
                .one_or_none()
            )
            if row is not None and (
                row["body_id"] != body_id
                or row["sha256"] != reference["sha256"]
                or row["kind"] != registration["kind"]
            ):
                raise ServiceFault("conflict", 409)
            return row is not None

        bound = capture.prepare(
            "configuration_body",
            body_id,
            key,
            digest([registration["kind"], reference]),
            len(encoded),
            guard=preflight,
        )

        def mutate(connection: Connection) -> dict[str, Any]:
            row = (
                connection.execute(
                    text("SELECT * FROM control.definitions WHERE name=:name AND version=:version"),
                    reference,
                )
                .mappings()
                .one_or_none()
            )
            if row is not None and (
                row["sha256"] != reference["sha256"] or row["kind"] != registration["kind"]
            ):
                raise ServiceFault("conflict", 409)
            actual_id = row["body_id"] if row is not None else body_id
            retention = ConfigurationRetention(self.store)
            if row is not None:
                retention.require(connection, actual_id)
                present = connection.execute(
                    text("SELECT 1 FROM payload.definition_bodies WHERE body_id=:id"),
                    {"id": actual_id},
                ).scalar_one_or_none()
                if present is None:
                    raise ServiceFault("definition_unavailable", 404)
            else:
                retention.seconds(connection)
                charge(connection, 2048, len(encoded))
                connection.execute(
                    text(
                        "INSERT INTO control.definitions(name,version,sha256,kind,body_id) "
                        "VALUES (:name,:version,:sha256,:kind,:body)"
                    ),
                    {**reference, "kind": registration["kind"], "body": actual_id},
                )
                retention.bind(connection, actual_id, capture=bound)
                connection.execute(
                    text("INSERT INTO payload.definition_bodies VALUES (:id,CAST(:body AS jsonb))"),
                    {"id": actual_id, "body": encoded.decode()},
                )
                if bound is not None:
                    capture.complete(connection, bound, encoded, [registration["kind"], reference])
            return {
                "receiptId": str(uuid4()),
                "commandId": registration["commandId"],
                "bodySha256": hashlib.sha256(encoded).hexdigest(),
                "recordedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "state": "recorded",
                "statusPath": self.base + definition_path(reference),
            }

        result = CommandLedger(self.store).execute(
            identity,
            self._target("definitions"),
            content,
            lock_revision=lambda connection: 0,
            mutate=mutate,
            creation=True,
        )

        if bound is not None:
            capture.publish("configuration_body", body_id)
        return result

    def read(self, identity: AuthenticatedIdentity, reference: dict[str, str]) -> dict[str, Any]:
        """Review exact private content; a retained reference alone is insufficient."""
        validate_record("DefinitionRef", reference)
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                self.store.authorize(
                    connection, identity.principal_id, "owner:records:read", identity.receiver_id
                )
                self.store.assert_identity_current(connection, identity)
                return self._body(connection, reference)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _body(self, connection: Connection, reference: dict[str, str]) -> dict[str, Any]:
        rows = read_locked(
            connection,
            "SELECT d.body_id,b.registration FROM control.definitions d LEFT JOIN "
            "payload.definition_bodies b USING(body_id) WHERE d.name=:name AND "
            "d.version=:version AND d.sha256=:sha256 "
            "AND (b.registration IS NULL OR b.registration->>'kind'=d.kind)",
            reference,
        )
        if not rows:
            raise ServiceFault("definition_unavailable", 404)
        if len(rows) != 1:
            raise ServiceFault("definition_unavailable")
        retained = rows[0]
        ConfigurationRetention(self.store).require(connection, retained["body_id"])
        body = retained["registration"]
        if body is None:
            raise ServiceFault("definition_unavailable", 404)
        try:
            registration = dict(body)
            digest = KnownValues.digest(("digest", registration, reference))
            if not self._known.known(digest):
                registration = verify_definition(registration, reference)
                self._known.remember(digest)
            return registration
        except ServiceFault:
            raise ServiceFault("definition_unavailable") from None

    @staticmethod
    def _slot(kind: str, name: str) -> str:
        return kind if kind in {"policy", "limits"} else f"{kind}:{name}"

    def _validate_change(
        self, connection: Connection, command: dict[str, Any], previous: dict[str, Any] | None
    ) -> dict[str, Any] | None:
        """Check exact authority change before reservation and again before source SQL."""
        kind, reference = command["kind"], command["definitionRef"]
        if command["command"] == "revoke":
            if kind in {"policy", "limits"} and (
                previous is None or previous["definitionRef"] != reference
            ):
                raise ServiceFault("conflict", 409)
            latest = self._latest(connection, kind, reference)
            if latest is None or latest["state"] == "revoked":
                raise ServiceFault("conflict", 409)
            return None
        registered = self._body(connection, reference)
        if registered["kind"] != kind:
            raise ServiceFault("conflict", 409)
        self._validate(registered)
        if kind == "limits":
            defaults = reference_limits()
            if any(
                registered["body"][name] != defaults[name]
                for name in LOCAL_FIELDS | {"replayRetentionSeconds"}
            ):
                raise ServiceFault("local_limit_reconfiguration_unavailable", 400)
        return registered

    def change(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """CAS exact activations; revocation retains safe lifecycle under storage pressure."""
        command = decode_body(content)
        validate_record("ActivationCommand", command)
        if type(command["expectedRevision"]) is not int:
            raise ServiceFault("invalid_request", 400)
        kind, reference = command["kind"], command["definitionRef"]
        slot = self._slot(kind, reference["name"])
        target = self._target("activations")
        revoke = command["command"] == "revoke"
        renewal_key = (
            uuid5(self.agent, f"goal_renewal_policy:{identity.principal_id}:{command['commandId']}")
            if kind == "renewal_policy" and not revoke
            else None
        )
        capture = (
            PolicyActivationCapture(self.store, identity, target, kind, command)
            if kind in {"policy", "limits"}
            else None
        )
        previous_slot: dict[str, Any] | None = None
        prepared: PreparedAuthorityChange | None = None

        def lock_revision(connection: Connection) -> int:
            nonlocal previous_slot
            previous_slot = activation_slot(connection, slot)
            return int(previous_slot["revision"]) if previous_slot is not None else 0

        def mutate(connection: Connection) -> dict[str, Any]:
            previous = dict(previous_slot["record"]) if previous_slot is not None else None
            recovery_sequence = (
                capture.sequence(connection, previous_slot, prepared) if capture is not None else 0
            )
            revoke_current = previous is not None and previous["definitionRef"] == reference
            registered = self._validate_change(connection, command, previous)
            if registered is not None and renewal_key is not None:
                # Bind renewal to the original root under this same authority transaction.
                from mycelial.services.goals import GoalStore
                from mycelial.services.renewal import RenewalStore

                RenewalStore(GoalStore(self.store)).activate(
                    connection, registered["body"], reference, renewal_key
                )
            now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            if (
                previous is not None
                and previous["state"] == "active"
                and (command["command"] == "activate" or revoke_current)
            ):
                previous.update(
                    state="superseded" if command["command"] == "activate" else "revoked",
                    changedAt=now,
                )
                connection.execute(
                    text(
                        "UPDATE control.definition_activations SET record=CAST(:record AS jsonb) "
                        "WHERE activation_id=:id"
                    ),
                    {
                        "record": rfc8785.dumps(previous).decode(),
                        "id": UUID(previous["activationId"]),
                    },
                )
            record = {
                "activationId": str(
                    capture.activation_id
                    if capture is not None and prepared is not None
                    else uuid4()
                ),
                "agentId": str(self.agent),
                "ownerId": self.store.settings.owner_id,
                "kind": kind,
                "definitionRef": reference,
                "revision": command["expectedRevision"] + 1,
                "state": "active" if command["command"] == "activate" else "revoked",
                "activatedByPrincipalId": str(identity.principal_id),
                "activatedAt": now,
                "changedAt": now,
            }
            charge(connection, 2048, 0, safety=revoke)
            connection.execute(
                text(
                    "INSERT INTO control.definition_activations VALUES (:id,CAST(:record AS jsonb))"
                ),
                {"id": UUID(record["activationId"]), "record": rfc8785.dumps(record).decode()},
            )
            if capture is not None and prepared is not None:
                capture.save(connection, prepared, record)
            connection.execute(
                text(
                    "INSERT INTO control.activation_slots"
                    "(slot,revision,activation_id,recovery_sequence) "
                    "VALUES (:slot,:revision,:id,:sequence) ON CONFLICT(slot) DO UPDATE SET "
                    "revision=EXCLUDED.revision,activation_id=EXCLUDED.activation_id,"
                    "recovery_sequence=EXCLUDED.recovery_sequence"
                ),
                {
                    "slot": slot,
                    "revision": record["revision"],
                    "sequence": recovery_sequence,
                    "id": (
                        UUID(previous["activationId"])
                        if command["command"] == "revoke"
                        and not revoke_current
                        and previous is not None
                        else UUID(record["activationId"])
                    ),
                },
            )
            return record

        def publish() -> None:
            if renewal_key is not None:
                AccountingCapture(self.store).publish(renewal_key)
            if capture is not None and needs_publication:
                capture.publish()

        try:
            needs_publication = False
            if capture is not None:
                prepared, needs_publication = capture.prepare(
                    lambda connection, previous: self._validate_change(
                        connection, command, previous
                    )
                )
            return CommandLedger(self.store, safety=revoke).execute(
                identity,
                target,
                content,
                lock_revision=lock_revision,
                mutate=mutate,
                after_commit=publish,
            )
        except ServiceFault as error:
            from mycelial.services.recovery_records import capture_unavailable

            if (
                capture is None
                or not revoke
                or not capture_unavailable(error)
                or error.code == "content_expired"
            ):
                raise
            capture.revoke_without_proof(error)

    def activations(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """List bounded owner-private lifecycle records with query-bound continuations."""
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                self.store.authorize(
                    connection, identity.principal_id, "owner:records:read", identity.receiver_id
                )
                self.store.assert_identity_current(connection, identity)
                after = query.after(
                    identity.principal_id,
                    UUID(self.store.settings.network_id),
                    f"activations:{self.agent}",
                )
                rows = list(
                    connection.execute(
                        text(
                            "SELECT activation_id,record FROM control.definition_activations WHERE "
                            "activation_id>:after ORDER BY activation_id LIMIT :limit"
                        ),
                        {"after": after, "limit": query.page.limit + 1},
                    ).mappings()
                )
                result: dict[str, Any] = {
                    "items": [dict(row["record"]) for row in rows[: query.page.limit]]
                }
                if len(rows) > query.page.limit:
                    result["nextCursor"] = query.cursor(
                        rows[query.page.limit - 1]["activation_id"],
                        identity.principal_id,
                        UUID(self.store.settings.network_id),
                        f"activations:{self.agent}",
                    )
                return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    @staticmethod
    def _latest(
        connection: Connection, kind: str, reference: dict[str, str]
    ) -> dict[str, Any] | None:
        rows = read_locked(
            connection,
            "SELECT record FROM control.definition_activations WHERE record->>'kind'=:kind "
            "AND record->'definitionRef'->>'sha256'=:digest "
            "AND record->'definitionRef'=CAST(:ref AS jsonb) "
            "ORDER BY (record->>'revision')::bigint DESC LIMIT 1",
            {"kind": kind, "digest": reference["sha256"], "ref": rfc8785.dumps(reference).decode()},
        )
        return dict(rows[0]["record"]) if rows else None

    def require_definition(
        self, connection: Connection, kind: str, reference: dict[str, str], *, pinned: bool = False
    ) -> dict[str, Any]:
        """Fence exact methods/handlers; superseded pins survive until exact revocation.

        This establishes owner activation only. Installed image/profile checks,
        context authority and worker isolation remain independently mandatory.
        """
        if kind not in {"planning_method", "custom_handler", "goal_type", "renewal_policy"}:
            raise ServiceFault("definition_unavailable", 403)
        validate_record("DefinitionRef", reference)
        self._lock_authority(connection)
        latest = self._latest(connection, kind, reference)
        if latest is None or latest["state"] == "revoked":
            raise ServiceFault("definition_unavailable", 403)
        if not pinned:
            current = read_locked_value(
                connection,
                "SELECT a.record FROM control.activation_slots s JOIN "
                "control.definition_activations a USING(activation_id) WHERE s.slot=:slot",
                {"slot": self._slot(kind, reference["name"])},
            )
            if (
                current is None
                or current["state"] != "active"
                or current["definitionRef"] != reference
            ):
                raise ServiceFault("definition_unavailable", 403)
        registration = self._body(connection, reference)
        if registration["kind"] != kind:
            raise ServiceFault("definition_unavailable", 403)
        # Registration validates application schemas before storing immutable
        # content. _body rechecks its exact digest on every read. Do not launch
        # a cold schema helper while holding the global storage lock: that can
        # block fresh authentication proofs past their control-query deadline.
        # Shape, owner, fingerprint and current activation/revocation checks
        # still run here; job input/output validation remains independent.
        self._validate_stored(registration, check_schemas=False)
        return dict(registration["body"])

    def require_publication(self, connection: Connection, topic: PolicySlot) -> None:
        """Recheck a current authority slot before an exact dependent grant can be used."""
        slot = activation_slot(connection, topic)
        require_policy_publication(self.store, connection, topic, slot)
        if slot is not None and slot["record"]["state"] != "active":
            raise ServiceFault("policy_unavailable", 403)

    def current(self, connection: Connection, kind: str) -> tuple[dict[str, Any], dict[str, Any]]:
        """Read singleton authority under the shared mutation lock; never cache grants."""
        if kind not in {"policy", "limits"}:
            raise ServiceFault("invalid_request", 400)
        self._lock_authority(connection)
        row = activation_slot(connection, kind)
        require_policy_publication(self.store, connection, cast(PolicySlot, kind), row)
        if row is None or row["record"]["state"] != "active":
            raise ServiceFault("policy_unavailable", 403)
        record = row["record"]
        registration = self._body(connection, record["definitionRef"])
        self._validate_stored(registration)
        return dict(record), dict(registration["body"])

    def decide(
        self, connection: Connection, operation: str, trusted_facts: dict[str, Any]
    ) -> PolicySnapshot:
        """Evaluate trusted adapter facts inside its owning dispatch/acceptance transaction.

        Caller first holds any coordinator fence, then this takes storage usage;
        disk evidence follows. Identity/membership/job/approval checks are separate
        mandatory broker guards, never supplied as policy facts or overridden here.
        """
        record, policy = self.current(connection, "policy")
        return PolicySnapshot(
            UUID(record["activationId"]),
            record["revision"],
            record["definitionRef"]["sha256"],
            evaluate_policy(policy, operation, trusted_facts, self.registry),
        )

    def require_inline_input(self, connection: Connection, purpose: str) -> None:
        """Require the owner's current initial-input exception as well as sharing rules."""
        if purpose == "work.request.inline":
            _, policy = self.current(connection, "policy")
            if policy.get("allowInlineInput", False) is not True:
                raise ServiceFault("inline_input_denied", 403)

    def assert_current(self, connection: Connection, snapshot: PolicySnapshot) -> None:
        """Reject unconsumed policy evidence after any activation/revocation revision."""
        record, _ = self.current(connection, "policy")
        if (
            record["activationId"] != str(snapshot.activation_id)
            or record["revision"] != snapshot.revision
            or record["definitionRef"]["sha256"] != snapshot.sha256
        ):
            raise ServiceFault("policy_changed", 403)
        if snapshot.decision.effect != "allow":
            # Only an exact broker claim/consumption path can satisfy an approval;
            # this general guard cannot turn a policy decision into a grant.
            raise ServiceFault("policy_denied", 403)

    def limits(
        self, connection: Connection, inherited: list[dict[str, int]] | None = None
    ) -> dict[str, Any]:
        """Defaults precede any override; a revoked/missing activated body fails closed."""
        self._lock_authority(connection)
        exists = read_locked_value(
            connection, "SELECT 1 FROM control.activation_slots WHERE slot='limits'", {}
        )
        profile = reference_limits() if exists is None else self.current(connection, "limits")[1]
        return effective_limits(profile, inherited or ())
