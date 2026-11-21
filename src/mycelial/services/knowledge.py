"""Retain typed evidence behind a replaceable, owner-private knowledge boundary.

Only installed, reviewed adapters can ingest observations. Their fact schemas must
exclude credentials and minimise subject/context/source labels. Neither peer JSON
nor an observation can install a fact type or grant external-system authority.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.schema_validation import validate_instance, validate_schemas
from mycelial.services.contracts import validate_record
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.origins import OriginStore
from mycelial.services.pagination import PageQuery
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    local_record_deadline,
    prepare_records,
    publish_records,
    record_clock,
    require_record,
)
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body, decode_value

BUCKET_LIMIT = 128
RECORD_BYTES = 16384


@dataclass(frozen=True)
class FactType:
    """An installed owner-approved schema and source policy, identified by its digest.

    Accepted source IDs attest a local check/adapter, never the text of a peer
    report. Optional precedence is strongest first. With no precedence all
    contradictions block. A new trusted observation may explicitly supersede one
    earlier observation in the same fact/subject/context; mere arrival does not.
    """

    name: str
    version: str
    schema: bytes
    sources: tuple[str, ...]
    fresh_seconds: int = 300
    precedence: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate finite installed configuration before it can label any evidence."""
        if (
            type(self.schema) is not bytes
            or not isinstance(self.sources, tuple)
            or not 1 <= len(self.sources) <= 64
            or len(set(self.sources)) != len(self.sources)
            or any(
                not isinstance(s, str) or not 1 <= len(s) <= 256 or "\x00" in s
                for s in self.sources
            )
            or type(self.fresh_seconds) is not int
            or not 1 <= self.fresh_seconds <= 604800
            or not isinstance(self.precedence, tuple)
            or (self.precedence and set(self.precedence) != set(self.sources))
            or len(set(self.precedence)) != len(self.precedence)
        ):
            raise ServiceFault("invalid_request", 400)
        validate_schemas([decode_body(self.schema)])
        validate_record("DefinitionRef", self.reference)

    @property
    def reference(self) -> dict[str, Any]:
        """Pin schema, accepted sources, precedence and freshness as one immutable definition."""
        return definition_reference(
            dict(
                name=self.name,
                version=self.version,
                schema=decode_body(self.schema),
                sources=list(self.sources),
                freshSeconds=self.fresh_seconds,
                precedence=list(self.precedence),
            )
        )


def assess_time(
    fact: FactType, observed: datetime | None, received: datetime, delete_by: datetime
) -> tuple[str, datetime]:
    """Apply source time independently of retention, without future-time leeway."""
    if observed is None:
        return "untrusted", received
    if observed.tzinfo is None or observed > received:
        return "invalid", received
    fresh_until = min(observed, received) + timedelta(seconds=fact.fresh_seconds)
    return "validated", min(fresh_until, delete_by)


@dataclass(frozen=True)
class DecisionEvidence:
    """A minimised decision input, never authentication, permission or an external reservation."""

    value: Any
    observation_ids: tuple[UUID, ...]
    valid_until: datetime


class KnowledgeReader(Protocol):
    """Allow applications to replace persistence without bypassing evidence eligibility."""

    def read(self, identity: AuthenticatedIdentity, observation: UUID) -> dict[str, Any]:
        """Read owner-private observation metadata."""
        ...

    def page(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Read one bounded owner-private page."""
        ...

    def require_decision(
        self, connection: Connection, fact: FactType, subject: str, context: str
    ) -> DecisionEvidence:
        """Require current, unambiguous evidence in the caller authority transaction."""
        ...


class KnowledgeStore:
    """PostgreSQL knowledge metadata, referencing separately retained original content.

    The common authority lock serializes insertion/conflict views with original
    content and policy changes. Bucket and storage limits bound history scans;
    reaching the limit refuses new evidence rather than discarding contradictions.
    """

    def __init__(self, store: ControlStore) -> None:
        """Bind metadata and content to one provisioned local owner and agent."""
        self.store, self.goals, self.origins = store, GoalStore(store), OriginStore(store)
        self.agent = UUID(store.settings.instance_id)

    def record(
        self,
        identity: AuthenticatedIdentity,
        observation: UUID,
        content: UUID,
        fact: FactType,
        *,
        subject: str,
        context: str,
        source: str,
        source_kind: str = "local_check",
        checked: bool = False,
        observed_at: datetime | None = None,
        supersedes: UUID | None = None,
    ) -> dict[str, Any]:
        """Reserve independent observation bounds before the actual owner transaction."""
        args: dict[str, Any] = dict(
            subject=subject,
            context=context,
            source=source,
            source_kind=source_kind,
            checked=checked,
            observed_at=observed_at,
            supersedes=supersedes,
        )
        item = RecordAdmission("observation", str(observation), "0" * 64)
        with self.store.pools.ordinary.begin() as connection:
            self.goals._owner(connection, identity)
            self.store.authorize(
                connection, identity.principal_id, "owner:policy:manage", identity.receiver_id
            )
            self.store.authorize(
                connection, identity.principal_id, "owner:artifact:manage", identity.receiver_id
            )
        publish_records(self.store, (item,))
        proposed = self._record(identity, observation, content, fact, _preparing=True, **args)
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
            retained = self.origins.load(connection, content)
            if not retained.control_retention_allowed:
                raise ServiceFault("control_retention_not_permitted", 403)

        prepare_records(self.store, (proposed,), authorize)
        self._record(identity, observation, content, fact, **args)
        publish_records(self.store, (proposed,))
        return self.read(identity, observation)

    def _record(
        self,
        identity: AuthenticatedIdentity,
        observation: UUID,
        content: UUID,
        fact: FactType,
        *,
        subject: str,
        context: str,
        source: str,
        source_kind: str = "local_check",
        checked: bool = False,
        observed_at: datetime | None = None,
        supersedes: UUID | None = None,
        _preparing: bool = False,
    ) -> dict[str, Any] | RecordAdmission:
        """Record only owner-ingested or separately authorised derived original content.

        `checked` is a local adapter assertion, never accepted from a wire report.
        Peers remain reported even if they claim to have performed verification.
        Exact retries retain the first receipt/freshness/retention; changed binding
        conflicts. Original content registration owns lineage and retention consent.
        """
        if type(checked) is not bool or source_kind not in {
            "local_check",
            "external_adapter",
            "peer_report",
        }:
            raise ServiceFault("invalid_request", 400)
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.goals._owner(connection, identity)
                self.store.authorize(
                    connection, identity.principal_id, "owner:policy:manage", identity.receiver_id
                )
                self.store.authorize(
                    connection, identity.principal_id, "owner:artifact:manage", identity.receiver_id
                )
                now = record_clock(
                    self.store, connection, "observation", str(observation), datetime.now(UTC)
                )
                existing = self._load(connection, observation, missing_ok=True)
                # Binding includes source time, but never server receipt time.
                binding: dict[str, Any] = dict(
                    content=str(content),
                    fact=fact.reference,
                    subject=subject,
                    context=context,
                    source=source,
                    sourceKind=source_kind,
                    checked=checked,
                    observedAt=observed_at.isoformat() if observed_at is not None else None,
                    supersedes=str(supersedes) if supersedes else None,
                )
                fingerprint = hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
                if existing is not None:
                    if existing["binding_sha256"] != fingerprint:
                        raise ServiceFault("observation_conflict", 409)
                    return self._view(connection, existing)
                retained = self.origins.load(connection, content)
                if not retained.control_retention_allowed:
                    raise ServiceFault("control_retention_not_permitted", 403)
                # Validate opaque JSON; never interpret paths, URLs or executable formats.
                try:
                    value = decode_value(retained.data, max_bytes=65536)
                    if rfc8785.dumps(value) != retained.data:
                        raise ValueError
                except ValueError, TypeError:
                    raise ServiceFault("invalid_request", 400) from None
                validate_instance(decode_body(fact.schema), value)
                until_delete = self._knowledge_expiry(
                    connection, now, datetime.fromisoformat(retained.retention["deleteBy"])
                )
                first_until = local_record_deadline(
                    self.store, connection, "observation", str(observation)
                )
                if first_until is not None:
                    until_delete = min(until_delete, first_until)
                assessment, until = assess_time(fact, observed_at, now, until_delete)
                trusted = checked and source_kind != "peer_report" and source in fact.sources
                record: dict[str, Any] = dict(
                    observationId=str(observation),
                    agentId=str(self.agent),
                    factTypeRef=fact.reference,
                    subject=subject,
                    contextKey=context,
                    contentId=str(content),
                    sourceKind=source_kind,
                    sourceRef=source,
                    sourceAssurance="checked" if trusted else "reported",
                    timestampAssessment=assessment,
                    receivedAt=timestamp(now),
                    freshUntil=timestamp(until),
                    retention={**retained.retention, "deleteBy": timestamp(until_delete)},
                    decisionView="eligible"
                    if trusted and assessment == "validated"
                    else "unverified",
                )
                if observed_at is not None and observed_at.tzinfo is not None:
                    record["observedAt"] = timestamp(observed_at)
                if supersedes:
                    previous = self._load(connection, supersedes)
                    if previous is None:
                        raise ServiceFault("not_found", 404)
                    if (
                        not trusted
                        or previous["bucket"] != self._bucket(fact.reference, subject, context)
                        or observed_at is None
                        or observed_at.tzinfo is None
                        or assessment != "validated"
                        or (
                            "observedAt" in previous["record"]
                            and observed_at
                            <= datetime.fromisoformat(previous["record"]["observedAt"])
                        )
                    ):
                        raise ServiceFault("invalid_supersession", 409)
                    record["supersedesObservationId"] = str(supersedes)
                validate_record("ObservationRecord", record)
                encoded = rfc8785.dumps(record)
                if len(encoded) > RECORD_BYTES:
                    raise ServiceFault("payload_too_large", 413)
                bucket = self._bucket(fact.reference, subject, context)
                count = connection.execute(
                    text("SELECT count(*) FROM control.observations WHERE bucket=:bucket"),
                    {"bucket": bucket},
                ).scalar_one()
                if count >= BUCKET_LIMIT:
                    raise ServiceFault("knowledge_capacity", 429)
                admission = RecordAdmission(
                    "observation",
                    str(observation),
                    fingerprint,
                    maximum_bytes=RECORD_BYTES,
                    source_bounds=(until_delete,),
                    source_bindings=binding,
                    collected_at=now,
                )
                if _preparing:
                    return admission
                until_delete = (
                    complete_record(
                        self.store,
                        connection,
                        "observation",
                        str(observation),
                        encoded,
                        binding,
                        until=until_delete,
                        binding=fingerprint,
                    )
                    or until_delete
                )
                bind_quota_owner(
                    connection, uuid5(observation, "knowledge-observation"), fingerprint
                )
                charge(connection, RECORD_BYTES + 1024, 0)
                rank = fact.precedence.index(source) if trusted and fact.precedence else 0
                connection.execute(
                    text(
                        "INSERT INTO control.observations(observation_id,bucket,record,"
                        "binding_sha256,source_rank,retention_delete_by) VALUES "
                        "(:id,:bucket,CAST(:record AS jsonb),:binding,:rank,:delete_by)"
                    ),
                    dict(
                        id=observation,
                        bucket=bucket,
                        record=encoded.decode(),
                        binding=fingerprint,
                        rank=rank,
                        delete_by=until_delete,
                    ),
                )
                row = self._load(connection, observation)
                if row is None:
                    raise ServiceFault("not_found", 404)
                return record
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    @staticmethod
    def _bucket(reference: dict[str, Any], subject: str, context: str) -> str:
        return hashlib.sha256(rfc8785.dumps([reference, subject, context])).hexdigest()

    def _load(
        self, connection: Connection, observation: UUID, *, missing_ok: bool = False
    ) -> dict[str, Any] | None:
        row = (
            connection.execute(
                text("SELECT * FROM control.observations WHERE observation_id=:id"),
                {"id": observation},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            if missing_ok:
                return None
            raise ServiceFault("not_found", 404)
        validate_record("ObservationRecord", row["record"])
        if row["record"]["agentId"] != str(self.agent):
            raise ServiceFault("knowledge_unavailable")
        return dict(row)

    def _knowledge_expiry(
        self, connection: Connection, received_at: datetime, original_bound: datetime
    ) -> datetime:
        """Apply the observation's own operator/runtime ceiling from its first receipt.

        A value can be registered under another content class. That registration
        cannot substitute its lifetime for the independent observation lifetime.
        The initial result is pinned in the immutable observation record.
        """
        operator_seconds = connection.execute(
            text("SELECT knowledge_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one_or_none()
        if type(operator_seconds) is not int or operator_seconds < 1:
            raise ServiceFault("retention_unavailable")
        return min(
            original_bound,
            received_at
            + timedelta(
                seconds=min(operator_seconds, self.store.settings.knowledge_retention_seconds)
            ),
        )

    def _resolve(
        self, connection: Connection, bucket: str
    ) -> tuple[list[dict[str, Any]], dict[str, tuple[str, Any]]]:
        # Compare immutable content digests without loading every retained value
        # into control reads. Missing payloads after restore remain explicit.
        rows = [
            dict(row)
            for row in connection.execute(
                text(
                    "SELECT o.*, c.content_sha256, c.control_retention_allowed, "
                    "p.artifact_id IS NOT NULL AS present, "
                    "(p.metadata->'retention'->>'deleteBy')::timestamptz AS origin_delete_by "
                    "FROM control.observations o LEFT JOIN control.origin_contents c "
                    "ON c.artifact_id=(o.record->>'contentId')::uuid "
                    "LEFT JOIN payload.origin_contents p ON p.artifact_id=c.artifact_id "
                    "WHERE o.bucket=:bucket ORDER BY o.observation_id LIMIT :limit"
                ),
                {"bucket": bucket, "limit": BUCKET_LIMIT + 1},
            ).mappings()
        ]
        if len(rows) > BUCKET_LIMIT:
            raise ServiceFault("knowledge_capacity", 429)
        contents: dict[str, tuple[str, Any]] = {}
        now = datetime.now(UTC)
        for row in rows:
            record = row["record"]
            validate_record("ObservationRecord", record)
            if record["agentId"] != str(self.agent):
                raise ServiceFault("knowledge_unavailable")
            state = (
                "available" if row["present"] and row["control_retention_allowed"] else "missing"
            )
            try:
                if not isinstance(row["retention_delete_by"], datetime):
                    raise ServiceFault("source_evidence_missing", 409)
                require_record(self.store, connection, "observation", str(row["observation_id"]))
                effective = min(
                    RetentionLedger(self.store).bound(connection, UUID(record["contentId"])),
                    row["retention_delete_by"],
                )
            except ServiceFault:
                state = "missing"
            else:
                knowledge_ends = self._knowledge_expiry(
                    connection,
                    datetime.fromisoformat(record["receivedAt"]),
                    datetime.fromisoformat(record["retention"]["deleteBy"]),
                )
                if now >= min(
                    datetime.fromisoformat(record["retention"]["deleteBy"]),
                    effective,
                    knowledge_ends,
                ):
                    state = "expired"
            contents[record["observationId"]] = state, row["content_sha256"]
        current = [
            row
            for row in rows
            if row["record"]["decisionView"] == "eligible"
            and datetime.fromisoformat(row["record"]["freshUntil"]) > datetime.now(UTC)
        ]
        # A correction remains a correction after its content disappears. Never
        # resurrect superseded evidence because its replacement expired.
        superseded = {
            row["record"].get("supersedesObservationId")
            for row in rows
            if row["record"]["sourceAssurance"] == "checked"
            and row["record"]["timestampAssessment"] == "validated"
        }
        current = [row for row in current if row["record"]["observationId"] not in superseded]
        if current:
            rank = min(row["source_rank"] for row in current)
            current = [row for row in current if row["source_rank"] == rank]
        return current, contents

    def _view(self, connection: Connection, row: dict[str, Any]) -> dict[str, Any]:
        require_record(self.store, connection, "observation", str(row["observation_id"]))
        record = dict(row["record"])
        candidates, contents = self._resolve(connection, row["bucket"])
        record["contentState"] = contents[record["observationId"]][0]
        if record["decisionView"] == "eligible":
            if datetime.now(UTC) >= datetime.fromisoformat(record["freshUntil"]):
                record["decisionView"] = "stale"
            elif (
                any(
                    contents[candidate["record"]["observationId"]][0] != "available"
                    for candidate in candidates
                )
                or record["contentState"] != "available"
                or not any(
                    candidate["observation_id"] == row["observation_id"] for candidate in candidates
                )
            ):
                record["decisionView"] = "unverified"
            elif (
                len({contents[candidate["record"]["observationId"]][1] for candidate in candidates})
                > 1
            ):
                record["decisionView"] = "ambiguous"
        validate_record("ObservationRecord", record)
        return record

    def require_decision(
        self, connection: Connection, fact: FactType, subject: str, context: str
    ) -> DecisionEvidence:
        """Fail closed inside the caller's authority transaction before dependent work.

        Call again at every planning/policy/dispatch recheck; a cached result grants
        no authority. External authoritative state must still be checked separately.
        """
        self.goals.lock(connection)
        rows, contents = self._resolve(connection, self._bucket(fact.reference, subject, context))
        if not rows or any(
            contents[row["record"]["observationId"]][0] != "available" for row in rows
        ):
            raise ServiceFault("knowledge_evidence_missing", 409)
        values = {contents[row["record"]["observationId"]][1] for row in rows}
        if len(values) != 1:
            raise ServiceFault("knowledge_ambiguous", 409)
        retained = self.origins.load(connection, UUID(rows[0]["record"]["contentId"]))
        return DecisionEvidence(
            decode_value(retained.data, max_bytes=65536),
            tuple(row["observation_id"] for row in rows),
            min(datetime.fromisoformat(row["record"]["freshUntil"]) for row in rows),
        )

    def read(self, identity: AuthenticatedIdentity, observation: UUID) -> dict[str, Any]:
        """Inspect metadata and explicit content availability without exposing values."""
        try:
            with self.store.pools.control.begin() as connection:
                self.goals._owner(connection, identity)
                row = self._load(connection, observation)
                if row is None:
                    raise ServiceFault("not_found", 404)
                return self._view(connection, row)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def page(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Use query-bound UUID keysets and recheck owner access on every page."""
        try:
            with self.store.pools.control.begin() as connection:
                self.goals._owner(connection, identity)
                network = UUID(self.store.settings.network_id)
                kind = f"observations:{self.agent}"
                after = query.after(identity.principal_id, network, kind)
                ids = list(
                    connection.execute(
                        text(
                            "SELECT observation_id FROM control.observations WHERE "
                            "observation_id>:after ORDER BY observation_id LIMIT :limit"
                        ),
                        {"after": after, "limit": query.page.limit + 1},
                    ).scalars()
                )
                items = []
                for observation in ids[: query.page.limit]:
                    row = self._load(connection, observation)
                    if row is None:
                        raise ServiceFault("not_found", 404)
                    items.append(self._view(connection, row))
                result: dict[str, Any] = {"items": items}
                if len(ids) > query.page.limit:
                    result["nextCursor"] = query.cursor(
                        ids[query.page.limit - 1], identity.principal_id, network, kind
                    )
                return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
