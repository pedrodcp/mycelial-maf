"""Give the filled successor of a lost agent the next capture epoch (steps R2 and R3).

This is the rollover of a planned stop, but the old source is lost. So these steps read
the fenced successor and signed custody only. No intent is settled because the successor
does not know it: each one stays open, with one exception that ``_open_quota`` explains.

Each producer of the lost agent gets a new key, and the registry revokes the old one. A
copy of the old computer can therefore write nothing in the new epoch. The enrollment of
every producer is part of the activation, so the new epoch covers its scopes from the first
change, and a service that starts without a profile is refused.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.operator import grant_runtime
from mycelial.services.recovery_accounting_change_types import QuotaAccountingState
from mycelial.services.recovery_baseline import FencedBaseline, require_unchanged_source
from mycelial.services.recovery_coverage import covered_scopes
from mycelial.services.recovery_epoch_operator import (
    Settlement,
    _any,
    _columns,
    _fenced_source,
    _open_intents,
    _pin,
    _require_opening,
    linked_profile,
)
from mycelial.services.recovery_first_bound import receipt_trust
from mycelial.services.recovery_journal import (
    AccountingChangeIntent,
    AuthorityRegistration,
    ClientProfile,
    EpochSealData,
    OperatorRegistry,
    Scope,
    SourceRegistration,
)
from mycelial.services.restore_journal import VerifiedRestoreEvidence
from mycelial.services.settings import DatabaseSettings, ServiceFault

# The scopes that each producer writes. An enrolled producer without one of them would stop
# the service, and the new epoch would cover a scope that nobody can record.
_NEEDED: dict[str, frozenset[Scope]] = {
    "journal": frozenset(
        {"accounting", "action", "child", "deletion", "delivery", "fencing", "session"}
    ),
    "accounting": frozenset({"accounting"}),
    "action": frozenset({"action"}),
    "authority": frozenset({"revocation"}),
    "retention_operator": frozenset({"deletion"}),
    "revocation_operator": frozenset({"revocation"}),
}
_FAMILIES = {"authority": frozenset({"membership_observations", "policy_activations"})}


@dataclass(frozen=True)
class SuccessorProducers:
    """Name the profile of each producer, for the closing epoch but with its new key.

    The service uses ``journal`` in each place that has no profile of its own. The two
    operator profiles belong to people, so the service must never have them. Without one of
    them, the new epoch does not cover ``deletion`` or ``revocation``.
    """

    journal: ClientProfile
    retention_operator: ClientProfile | None = None
    revocation_operator: ClientProfile | None = None
    accounting: ClientProfile | None = None
    action: ClientProfile | None = None
    authority: ClientProfile | None = None

    def runtime(self) -> tuple[ClientProfile, ...]:
        """Return each different profile of the service."""
        values = (self.journal, self.accounting, self.action, self.authority)
        return tuple({_pin(value): value for value in values if value is not None}.values())

    def linked(self, baseline: FencedBaseline, registry_revision: int) -> SuccessorProducers:
        """Return the same producers for the epoch after the baseline of the successor."""
        changed = {
            name: linked_profile(value, baseline, registry_revision)
            for name, value in vars(self).items()
            if value is not None
        }
        return replace(self, **changed)


@dataclass(frozen=True)
class ReplacedKey:
    """Give one producer of the lost agent a new key and the Unix user that holds it."""

    old_key_id: str
    key_id: str
    public_key: str
    uid: int


def replace_producer_keys(
    registry: OperatorRegistry,
    baseline: FencedBaseline,
    keys: Sequence[ReplacedKey],
    producers: SuccessorProducers,
) -> OperatorRegistry:
    """Revoke every producer key of the lost agent and register its replacement.

    Apply this to the registry that ``propose_rollover`` returned, so that the custodian
    opens the epoch and ends the old keys in one step. A replacement keeps the service
    identity and the scopes of its producer and can add nothing. The registry must already
    give each producer the scopes that it needs, or the service could write no change.
    """
    wanted = {value.old_key_id: value for value in keys}
    authorities: list[AuthorityRegistration] = []
    for registration in registry.authorities:
        if registration.authorityRef == baseline.manifest.authorityRef:
            active = {
                source.keyId
                for source in registration.sources
                if source.role == "producer" and source.state == "active"
            }
            if not active or len(wanted) != len(keys) or wanted.keys() != active:
                # A producer that stays active could still write as the lost agent.
                raise ServiceFault("successor_producer_mismatch", 409)
            sources: list[SourceRegistration] = []
            for source in registration.sources:
                replaced = wanted.get(source.keyId)
                if replaced is None:
                    sources.append(source)
                    continue
                sources.append(source.model_copy(update={"state": "revoked"}))
                sources.append(
                    source.model_copy(
                        update={
                            "keyId": replaced.key_id,
                            "publicKey": replaced.public_key,
                            "uid": replaced.uid,
                        }
                    )
                )
            registration = registration.model_copy(update={"sources": sources})
        authorities.append(registration)
    # The registry model refuses a key or a key name that was used before.
    revised = OperatorRegistry.model_validate(
        registry.model_copy(update={"authorities": authorities}).model_dump()
    )
    _registered_uids(revised, baseline, producers)
    return revised


def _require_restored(connection: Connection, baseline: FencedBaseline) -> None:
    """Join the successor to the exact epoch and head from which it was filled."""
    manifest = baseline.manifest
    state = connection.execute(
        text("SELECT closed_epoch,head_sequence,head_sha256 FROM control.restore_state")
    ).one_or_none()
    if state is None:
        raise ServiceFault("successor_not_prepared", 409)
    if tuple(state) != (manifest.epoch, manifest.headSequence, manifest.headHash):
        # Custody has a later record. Project again and fill a new successor.
        raise ServiceFault("successor_head_changed", 409)


def _require_unenrolled(connection: Connection, tables: dict[str, dict[str, str]]) -> None:
    """Refuse a database in which a producer has already worked."""
    for table, columns in tables.items():
        if (
            table.startswith("recovery_")
            and "profile_sha256" in columns
            and _any(connection, f'SELECT 1 FROM control."{table}"')  # noqa: S608 -- catalogue.
        ):
            raise ServiceFault("successor_already_active", 409)


def _open_quota(connection: Connection, evidence: VerifiedRestoreEvidence) -> tuple[str, ...]:
    """Name an open quota reservation of the lost agent, which blocks each later charge.

    Custody permits one open quota reservation, and only its owner can end it. The owner
    is lost. Its charge can have committed in the lost database, but the bytes of that
    charge were lost too. The successor has no trace of it and its usage is not below the
    signed total before that charge, so ending the reservation gives nothing back.
    """
    found: list[str] = []
    ended = {
        signed.record.transactionId
        for signed in evidence.records
        if signed.record.phase == "commit"
    } | {
        value
        for signed in evidence.records
        if isinstance(signed.record.data, EpochSealData)
        for value in signed.record.data.abortedIntents
    }
    for signed in evidence.records:
        data = signed.record.data
        if (
            signed.record.phase != "intent"
            or signed.record.transactionId in ended
            or signed.recordHash in ended
            or not isinstance(data, AccountingChangeIntent)
            or not isinstance(data.plan.before, QuotaAccountingState)
        ):
            continue
        if signed.record.epoch != evidence.checkpoint.epoch:
            raise ServiceFault("successor_quota_unresolved", 409)
        before = data.plan.before
        storage = before.kind == "storage"
        usage = connection.execute(
            text(
                "SELECT control_bytes,payload_bytes FROM control.storage_usage"
                if storage
                else "SELECT control_bytes,payload_bytes FROM control.publication_usage "
                "WHERE principal_id=:subject"
            ),
            {} if storage else {"subject": UUID(data.plan.subjectId)},
        ).one_or_none()
        lowest = (before.controlBytes, before.payloadBytes)
        if usage is None:
            usage_known = lowest == (0, 0)
        else:
            usage_known = usage[0] >= lowest[0] and usage[1] >= lowest[1]
        if not usage_known:
            raise ServiceFault("successor_usage_below_custody", 409)
        found.append(signed.recordHash)
    return tuple(sorted(found))


def _enroll(
    connection: Connection,
    producers: SuccessorProducers,
    *,
    runtime: str,
    operator: str,
    uids: dict[str, int],
) -> None:
    """Pin each producer of the new epoch before the service can write anything."""
    owner = connection.execute(
        text("SELECT owner_id FROM control.instance WHERE singleton AND kind='agent'")
    ).scalar_one_or_none()
    if owner is None:
        raise ServiceFault("epoch_source_mismatch", 409)

    def insert(table: str, profile: ClientProfile, role: str | None = None, **more: Any) -> None:
        values: dict[str, Any] = {"singleton": True, "profile_sha256": _pin(profile)} | more
        if role is not None:
            values |= {"database_role": role, "source_uid": uids[profile.keyId]}
        connection.execute(
            text(
                f"INSERT INTO control.{table}({','.join(values)}) "  # noqa: S608 -- fixed names.
                f"VALUES ({','.join(f':{name}' for name in values)})"
            ),
            values,
        )

    def stream(profile: ClientProfile) -> dict[str, Any]:
        return {
            "authority_id": UUID(profile.authorityRef.id),
            "stream_id": UUID(profile.streamId),
            "epoch": profile.epoch,
            "service_id": UUID(profile.serviceId),
        }

    journal = producers.journal
    insert("recovery_capture_enrollment", journal, **stream(journal))
    insert(
        "recovery_accounting_enrollment",
        journal,
        authority_kind="agent",
        owner_id=owner,
        **stream(journal),
    )
    insert("recovery_work_enrollment", journal)
    insert("recovery_action_enrollment", journal)
    insert("recovery_child_changes_enrollment", journal, runtime)
    insert("recovery_delivery_enrollment", journal, runtime)
    accounting = producers.accounting or journal
    insert("recovery_accounting_changes_enrollment", accounting, runtime)
    insert("recovery_action_change_enrollment", producers.action or journal, runtime)
    insert("recovery_authority_enrollment", producers.authority or journal, runtime)
    if (person := producers.revocation_operator) is not None:
        insert("recovery_revocation_enrollment", person, authority_kind="agent", **stream(person))
    if (person := producers.retention_operator) is not None:
        insert(
            "recovery_retention_floor_enrollment",
            person,
            operator,
            owner_id=owner,
            **stream(person),
        )
    # The first record of any kind enrolls the producer. The owner's policy is that record.
    connection.execute(
        text(
            "INSERT INTO control.recovery_retention_enrollment(record_kind,profile_sha256,"
            "trust_sha256,producer_service_id,producer_key_id) "
            "VALUES('configuration_body',:profile,:trust,:service,:key)"
        ),
        {
            "profile": _pin(journal),
            "trust": receipt_trust(journal),
            "service": UUID(journal.serviceId),
            "key": journal.keyId,
        },
    )


def settle_successor(
    operator: DatabaseSettings,
    database: str,
    baseline: FencedBaseline,
    evidence: VerifiedRestoreEvidence,
    producers: SuccessorProducers,
    *,
    restore_id: UUID,
) -> Settlement:
    """Prove that the successor continues the exact accepted head, and find its coverage.

    ``restore_id`` is the restore that the operator confirms: the next step has no way back.

    The successor cannot prove that an intent of the lost agent rolled back, so each intent
    stays open in the new epoch, and the successor holds its identities.
    """
    checkpoint, manifest = evidence.checkpoint, baseline.manifest
    if (checkpoint.authorityRef, checkpoint.streamId, checkpoint.epoch) != (
        manifest.authorityRef,
        manifest.streamId,
        manifest.epoch,
    ) or (checkpoint.headSequence, checkpoint.headHash) != (
        manifest.headSequence,
        manifest.headHash,
    ):
        raise ServiceFault("epoch_journal_mismatch", 409)
    if manifest.authorityRef.kind != "agent":
        raise ServiceFault("restore_successor_unsupported", 409)
    with _fenced_source(operator, database, baseline) as connection:
        _require_restored(connection, baseline)
        if (
            connection.execute(text("SELECT restore_id FROM control.restore_state")).scalar_one()
            != restore_id
        ):
            raise ServiceFault("restore_id_not_confirmed", 409)
        _require_unenrolled(connection, _columns(connection))
        require_unchanged_source(connection, baseline)
        quota = _open_quota(connection, evidence)
        # Read the coverage that the activation will have, then undo the trial.
        trial = connection.begin_nested()
        try:
            uids = dict.fromkeys(_key_ids(producers), 0)
            _enroll(connection, producers, runtime="trial", operator="trial", uids=uids)
            covered = tuple(covered_scopes(connection))
        finally:
            trial.rollback()
    return Settlement(
        quota,
        tuple(
            value.recordHash for value in _open_intents(evidence) if value.recordHash not in quota
        ),
        None,
        covered,
        checkpoint.checkpointRevision,
    )


def _key_ids(producers: SuccessorProducers) -> set[str]:
    return {value.keyId for value in vars(producers).values() if value is not None}


def _registered_uids(
    registry: OperatorRegistry, baseline: FencedBaseline, producers: SuccessorProducers
) -> dict[str, int]:
    """Require that the active producers are exactly the new ones, and return their users."""
    registration = next(
        (
            value
            for value in registry.authorities
            if value.authorityRef == baseline.manifest.authorityRef
        ),
        None,
    )
    if registration is None or registration.activeEpoch != baseline.manifest.epoch + 1:
        raise ServiceFault("epoch_registry_mismatch", 409)
    active = {
        source.keyId: source
        for source in registration.sources
        if source.role == "producer" and source.state == "active"
    }
    for profile in vars(producers).values():
        if profile is not None and (
            (source := active.get(profile.keyId)) is None or source.serviceId != profile.serviceId
        ):
            raise ServiceFault("successor_producer_mismatch", 409)
    runtime = {value.keyId for value in producers.runtime()}
    people = {
        value.keyId
        for value in (producers.retention_operator, producers.revocation_operator)
        if value is not None
    }
    if runtime & people or active.keys() != runtime | people:
        raise ServiceFault("successor_producer_mismatch", 409)
    for name, profile in vars(producers).items():
        if profile is not None and not (
            _NEEDED[name] <= set(active[profile.keyId].scopes)
            and _FAMILIES.get(name, frozenset()) <= set(active[profile.keyId].revocationFamilies)
        ):
            raise ServiceFault("successor_scope_missing", 409)
    if producers.authority is None and not (
        "revocation" in active[producers.journal.keyId].scopes
        and _FAMILIES["authority"] <= set(active[producers.journal.keyId].revocationFamilies)
    ):
        raise ServiceFault("successor_scope_missing", 409)
    return {name: source.uid for name, source in active.items()}


def successor_profiles(
    baseline: FencedBaseline, evidence: VerifiedRestoreEvidence, producers: SuccessorProducers
) -> SuccessorProducers:
    """Return the profiles of the epoch that custody opened from this baseline.

    Save them before the activation: the database cannot be fenced again to repeat it.
    """
    _require_opening(baseline, evidence)
    seal = evidence.records[baseline.manifest.headSequence].record.data
    assert isinstance(seal, EpochSealData)  # noqa: S101 -- checked by the join above.
    return producers.linked(baseline, seal.registryRevision)


def activate_successor(
    operator: DatabaseSettings,
    database: str,
    baseline: FencedBaseline,
    evidence: VerifiedRestoreEvidence,
    registry: OperatorRegistry,
    producers: SuccessorProducers,
    *,
    runtime_role: str,
    operator_role: str,
    connection_limit: int = -1,
) -> SuccessorProducers:
    """Enroll the new producers and let the service connect, with every class closed.

    ``evidence`` comes from a fresh checkpoint of the new epoch. Write each returned
    profile to its protected file before the service starts. A repeated call finishes a
    release of the fence that failed. ``successor_profiles`` gives the same profiles.
    """
    if not -1 <= connection_limit <= 262143 or connection_limit == 0:
        raise ServiceFault("epoch_profile_mismatch", 400)
    linked = successor_profiles(baseline, evidence, producers)
    seal = evidence.records[baseline.manifest.headSequence].record.data
    assert isinstance(seal, EpochSealData)  # noqa: S101 -- checked by the join above.
    uids = _registered_uids(registry, baseline, producers)
    with _fenced_source(operator, database, baseline, release=connection_limit) as connection:
        _require_restored(connection, baseline)
        tables = _columns(connection)
        pin = connection.execute(
            text("SELECT profile_sha256 FROM control.recovery_capture_enrollment")
        ).scalar_one_or_none()
        if pin != _pin(linked.journal):
            _require_unenrolled(connection, tables)
            require_unchanged_source(connection, baseline)
            _enroll(connection, linked, runtime=runtime_role, operator=operator_role, uids=uids)
            coverage = seal.link.coverage
            if coverage is not None and not (
                set(coverage.scopes) <= set(covered_scopes(connection))
            ):
                raise ServiceFault("epoch_coverage_mismatch", 409)
            grant_runtime(connection, runtime_role)
    return linked
