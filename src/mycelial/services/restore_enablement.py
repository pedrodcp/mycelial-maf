"""Open one class of work on a restored agent, and close it when its evidence ends.

``enable_restored_class`` is the operator's step R4. It asks each live dependency first and
then reads the local facts in the transaction that writes the row, so no transaction waits
for a remote answer. ``RestoredClassWatcher`` runs in the service. It repeats the checks and
can only close a class: at once when an answer contradicts the row, and after
``WATCH_SECONDS`` when there is no answer.
"""

from __future__ import annotations

import hashlib
import secrets
import ssl
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Protocol, get_args
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.launcher_http import LauncherClient, LauncherConnection
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.database import require_schema
from mycelial.services.network_client import NetworkClient
from mycelial.services.recovery_coverage import lost_scopes
from mycelial.services.recovery_journal import (
    ClientProfile,
    JournalCheckpoint,
    JournalClient,
    Scope,
    protected_json,
)
from mycelial.services.restore_gate import RestoredClass, close_restored_class
from mycelial.services.settings import ServiceFault, ServiceSettings, _read_file
from mycelial.services.store import ControlStore, check_disk

DEFAULT_DURATION = timedelta(hours=24)
MAXIMUM_DURATION = timedelta(days=30)
WATCH_SECONDS = 60.0
WATCH_POLL_SECONDS = 15.0

# A class comes after each class that it needs. The database has the same list in
# ``control.restore_class_needs``.
NEEDS: dict[RestoredClass, tuple[RestoredClass, ...]] = {
    "configure": (),
    "goals": ("configure",),
    "external": ("configure", "goals"),
    "execute": ("configure", "goals"),
    "exchange": ("configure", "goals"),
    "disclose": ("configure", "goals", "exchange"),
    "delegate": ("configure", "goals", "exchange", "disclose", "execute"),
}
_OWN_SCOPES: dict[RestoredClass, frozenset[Scope]] = {
    "configure": frozenset({"revocation", "deletion"}),
    "goals": frozenset({"accounting", "fencing", "action"}),
    "external": frozenset({"action"}),
    "execute": frozenset({"session", "child"}),
    "exchange": frozenset({"delivery", "revocation"}),
    "disclose": frozenset({"deletion", "action"}),
    "delegate": frozenset(),
}
# These answers contradict an open class. Each other fault means "no answer".
_DENIALS = frozenset(
    {
        "restored_epoch_changed",
        "restored_head_changed",
        "restored_scope_not_covered",
        "restored_policy_not_active",
        "restored_limits_not_active",
        "restored_policy_changed",
        "restored_member_not_approved",
        "restored_owner_required",
    }
)


def required_scopes(restored: RestoredClass) -> frozenset[Scope]:
    """Return the scopes of a class and of each class that it needs."""
    return _OWN_SCOPES[restored].union(*(_OWN_SCOPES[name] for name in NEEDS[restored]))


def dependents(restored: RestoredClass) -> tuple[RestoredClass, ...]:
    """Return each class that cannot work without this one."""
    return tuple(name for name, needs in NEEDS.items() if restored in needs)


def _needs(restored: RestoredClass, wanted: RestoredClass) -> bool:
    return restored == wanted or wanted in NEEDS[restored]


class LiveChecks(Protocol):
    """Ask the live dependencies of the restored agent. Each call can be refused or fail."""

    def custody(self) -> JournalCheckpoint:
        """Return a fresh signed checkpoint."""

    def no_open_charge(self) -> None:
        """Refuse while a charge of this agent has an unknown result."""

    def membership(self) -> int:
        """Return the revision of the live, approved membership of this agent."""

    def launcher(self) -> bool:
        """Require an answer of the worker launcher; false when none is installed."""


class ServiceLiveChecks:
    """Ask with the identities of the service, so that the check proves its real paths."""

    def __init__(
        self,
        settings: ServiceSettings,
        *,
        network: NetworkClient | None = None,
        launcher: LauncherClient | None = None,
    ) -> None:
        """Use the clients of the running service, or make them on the first question."""
        self.settings, self._network, self._launcher = settings, network, launcher
        self._owned: NetworkClient | None = None

    def custody(self) -> JournalCheckpoint:
        """Return a checkpoint for a new challenge; the client verifies its signature."""
        path = self.settings.recovery_journal_profile
        if path is None:
            raise ServiceFault("journal_profile_required")
        profile = ClientProfile.model_validate(protected_json(Path(path), 65536))
        with JournalClient(Path(path)) as client:
            checkpoint = client.read_checkpoint(secrets.token_hex(32))
        if checkpoint.epoch != profile.epoch:
            raise ServiceFault("restored_epoch_changed", 409)
        return checkpoint

    def no_open_charge(self) -> None:
        """Ask custody for an open charge of the accounting producer."""
        path = self.settings.recovery_accounting_journal_profile
        if path is None:
            raise ServiceFault("journal_profile_required")
        try:
            with JournalClient(Path(path)) as client:
                client.read_open_quota()
        except ServiceFault as error:
            if error.code == "journal_not_found":
                return
            raise
        raise ServiceFault("restored_charge_open", 409)

    def membership(self) -> int:
        """Ask the network about this agent with its own service identity."""
        agent = UUID(self.settings.instance_id)
        (member,) = self._network_client().status([agent])["members"]
        if member["state"] != "approved":
            raise ServiceFault("restored_member_not_approved", 409)
        return int(member["revision"])

    def _network_client(self) -> NetworkClient:
        client = self._network or self._owned
        if client is not None:
            return client
        settings = self.settings
        if settings.network_agent_profile is None or settings.network_origin is None:
            raise ServiceFault("restored_network_required", 409)
        profile = load_agent_profile(Path(settings.network_agent_profile))
        if (str(profile.agent_id), str(profile.network_id)) != (
            settings.instance_id,
            settings.network_id,
        ):
            raise ServiceFault("network_identity_binding_mismatch")
        tls = ssl.create_default_context(cafile=settings.network_ca_file)
        self._owned = NetworkClient(
            settings.network_origin,
            UUID(settings.network_id),
            profile.token_client(tls),
            tls=tls,
        )
        return self._owned

    def launcher(self) -> bool:
        """Ask the launcher for its state. An agent with local workers has none."""
        if self._launcher is None:
            if self.settings.launcher_connection is None:
                return False
            self._launcher = LauncherClient(
                LauncherConnection.model_validate_json(
                    _read_file(Path(self.settings.launcher_connection), 65536, private=True)
                )
            )
        self._launcher.ready()
        return True

    def close(self) -> None:
        """Close only a client that this object made."""
        if self._owned is not None:
            self._owned.close()
            self._owned = None


def _policy(connection: Connection) -> UUID:
    """Return the active policy. Each copied activation is revoked, so it is a new one.

    The limits need a new activation too when the lost agent had its own: the service then
    admits no work without them, and never goes back to the defaults by itself.
    """
    row = connection.execute(
        text(
            "SELECT a.activation_id,a.record->>'state' FROM control.activation_slots s "
            "JOIN control.definition_activations a USING(activation_id) WHERE s.slot='policy'"
        )
    ).one_or_none()
    if row is None or row[1] != "active":
        raise ServiceFault("restored_policy_not_active", 409)
    if connection.execute(
        text(
            "SELECT EXISTS(SELECT FROM control.activation_slots s "
            "JOIN control.definition_activations a USING(activation_id) "
            "WHERE s.slot='limits' AND a.record->>'state'<>'active')"
        )
    ).scalar_one():
        raise ServiceFault("restored_limits_not_active", 409)
    return UUID(str(row[0]))


def _require_scopes(
    connection: Connection, checkpoint: JournalCheckpoint, wanted: frozenset[Scope]
) -> None:
    """Require the signed coverage and no local gap that custody does not know yet."""
    if not wanted <= set(checkpoint.coverageScopes) - lost_scopes(connection):
        raise ServiceFault("restored_scope_not_covered", 409)


def _require_epoch(connection: Connection, checkpoint: JournalCheckpoint) -> None:
    enrolled = connection.execute(
        text("SELECT e.epoch,e.stream_id,e.authority_id FROM control.recovery_capture_enrollment e")
    ).one_or_none()
    if enrolled is None or (enrolled[0], str(enrolled[1]), str(enrolled[2])) != (
        checkpoint.epoch,
        checkpoint.streamId,
        checkpoint.authorityRef.id,
    ):
        raise ServiceFault("restored_epoch_changed", 409)


def _require_owner(connection: Connection) -> None:
    if not connection.execute(
        text(
            "SELECT EXISTS(SELECT FROM control.principals p JOIN control.instance i "
            "ON p.owner_id=i.owner_id WHERE p.enabled "
            "AND p.kind IN ('owner_human','owner_service') "
            "AND NOT EXISTS(SELECT FROM control.identity_revocations r WHERE r.issuer=p.issuer "
            "AND r.kind='client' AND r.reference=p.client_id))"
        )
    ).scalar_one():
        raise ServiceFault("restored_owner_required", 409)


def _patient(connection: Connection) -> None:
    """Let a close wait for the transactions that already passed the gate."""
    connection.execute(text("SET LOCAL lock_timeout='10s'"))
    connection.execute(text("SET LOCAL statement_timeout='15s'"))


def _lock_classes(connection: Connection) -> None:
    """Put each enable and disable in one order. The gate takes the rows in the same order."""
    connection.execute(
        text("SELECT class FROM control.restore_enablements ORDER BY class FOR UPDATE")
    ).all()


def enable_restored_principal(
    engine: Engine, principal: UUID, *, credentials_replaced: bool
) -> None:
    """Let one restored principal sign in again; the copy disables each of them.

    The principal needs a new secret at its identity provider, because the lost computer
    can still have the old one. This database cannot see that secret, so the operator must
    confirm the change for each principal. A revoked client stays refused.
    """
    if credentials_replaced is not True:
        raise ServiceFault("restored_credentials_not_replaced", 409)
    try:
        with engine.begin() as connection:
            if (
                connection.execute(text("SELECT 1 FROM control.restore_state")).scalar_one_or_none()
                is None
            ):
                raise ServiceFault("restored_agent_required", 409)
            row = connection.execute(
                text(
                    "SELECT EXISTS(SELECT FROM control.identity_revocations r "
                    "WHERE r.issuer=p.issuer AND r.kind='client' AND r.reference=p.client_id) "
                    "FROM control.principals p WHERE p.principal_id=:id FOR UPDATE OF p"
                ),
                {"id": principal},
            ).one_or_none()
            if row is None:
                raise ServiceFault("principal_not_found", 404)
            if row[0]:
                raise ServiceFault("principal_revoked", 409)
            connection.execute(
                text("UPDATE control.principals SET enabled=true WHERE principal_id=:id"),
                {"id": principal},
            )
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None


def enable_restored_class(
    engine: Engine,
    restored: RestoredClass,
    live: LiveChecks,
    *,
    revision: int,
    duration: timedelta = DEFAULT_DURATION,
) -> dict[str, Any]:
    """Open or renew one class after all its checks (step R4), and return the evidence.

    ``revision`` is the present revision of the class, or zero. Of two operators with the
    same revision only one can write. No answer that is missing or old opens a class.
    """
    if restored not in NEEDS or type(revision) is not int or revision < 0:
        raise ServiceFault("invalid_restored_class", 400)
    if not timedelta(0) < duration <= MAXIMUM_DURATION:
        raise ServiceFault("invalid_restored_duration", 400)
    member = live.membership() if _needs(restored, "exchange") else None
    launcher = live.launcher() if _needs(restored, "execute") else None
    if _needs(restored, "goals"):
        live.no_open_charge()
    checkpoint = live.custody()
    try:
        with engine.begin() as connection:
            require_schema(connection, runtime=False)
            _patient(connection)
            # One operator at a time. The gate reads this row without a lock.
            state = connection.execute(
                text(
                    "SELECT restore_id,closed_epoch,head_sequence FROM control.restore_state "
                    "FOR UPDATE"
                )
            ).one_or_none()
            if state is None:
                raise ServiceFault("restored_agent_required", 409)
            if checkpoint.epoch <= state[1] or checkpoint.headSequence <= state[2]:
                raise ServiceFault("restored_head_changed", 409)
            _lock_classes(connection)
            present = connection.execute(
                text("SELECT revision FROM control.restore_enablements WHERE class=:class"),
                {"class": restored},
            ).scalar_one_or_none()
            if (present or 0) != revision:
                raise ServiceFault("restored_revision_conflict", 409)
            _require_epoch(connection, checkpoint)
            _require_scopes(connection, checkpoint, required_scopes(restored))
            _require_owner(connection)
            check_disk(connection)
            policy = _policy(connection) if restored != "configure" else None
            for needed in NEEDS[restored]:
                if not _open(connection, needed):
                    raise ServiceFault("restored_dependency_closed", 409)
            evidence: dict[str, Any] = {
                "class": restored,
                "restoreId": str(state[0]),
                "epoch": checkpoint.epoch,
                "headSequence": checkpoint.headSequence,
                "headHash": checkpoint.headHash,
                "checkpointRevision": checkpoint.checkpointRevision,
                "stateRoot": checkpoint.stateRoot,
                "scopes": sorted(required_scopes(restored)),
                "policyActivationId": None if policy is None else str(policy),
                "membershipRevision": member,
                "launcher": launcher,
            }
            digest = hashlib.sha256(rfc8785.dumps(evidence)).hexdigest()
            row = connection.execute(
                text(
                    "INSERT INTO control.restore_enablements AS e(class,revision,enabled,epoch,"
                    "head_sequence,head_sha256,policy_activation_id,evidence_sha256,starts_at,"
                    "ends_at) SELECT :class,1,true,:epoch,:sequence,:head,:policy,:evidence,now,"
                    "now+:seconds*interval '1 second' FROM clock_timestamp() AS now "
                    "ON CONFLICT(class) DO UPDATE SET revision=e.revision+1,enabled=true,"
                    "epoch=excluded.epoch,head_sequence=excluded.head_sequence,"
                    "head_sha256=excluded.head_sha256,"
                    "policy_activation_id=excluded.policy_activation_id,"
                    "evidence_sha256=excluded.evidence_sha256,starts_at=excluded.starts_at,"
                    "ends_at=excluded.ends_at,changed_at=clock_timestamp() "
                    "WHERE e.revision=:revision RETURNING revision,ends_at"
                ),
                {
                    "class": restored,
                    "epoch": checkpoint.epoch,
                    "sequence": checkpoint.headSequence,
                    "head": checkpoint.headHash,
                    "policy": policy,
                    "evidence": digest,
                    "seconds": duration.total_seconds(),
                    "revision": revision,
                },
            ).one_or_none()
            if row is None:
                raise ServiceFault("restored_revision_conflict", 409)
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None
    return evidence | {
        "revision": row[0],
        "endsAt": row[1].isoformat(),
        "evidenceSha256": digest,
    }


def _open(connection: Connection, restored: RestoredClass) -> bool:
    return bool(
        connection.execute(
            text(
                "SELECT EXISTS(SELECT FROM control.restore_enablements WHERE class=:class "
                "AND enabled AND clock_timestamp()>=starts_at AND clock_timestamp()<ends_at)"
            ),
            {"class": restored},
        ).scalar_one()
    )


def close_class_and_dependents(connection: Connection, restored: RestoredClass) -> list[str]:
    """Close a class and each class that needs it, so none opens again without its checks."""
    # Every path takes the rows in one order, as the gate does.
    return [
        name
        for name in sorted((restored, *dependents(restored)))
        if close_restored_class(connection, name)
    ]


def disable_restored_class(engine: Engine, restored: RestoredClass) -> list[str]:
    """Close a class (step R5). A stop needs no proof and no live answer."""
    if restored not in NEEDS:
        raise ServiceFault("invalid_restored_class", 400)
    try:
        with engine.begin() as connection:
            _patient(connection)
            # An enable that is not complete holds these rows. After the wait, each statement
            # below also sees a row that it added.
            _lock_classes(connection)
            return close_class_and_dependents(connection, restored)
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None


def gate_status(engine: Engine) -> dict[str, Any]:
    """Show the restore and each class, also one that was never opened."""
    try:
        with engine.begin() as connection:
            state = (
                connection.execute(text("SELECT * FROM control.restore_state"))
                .mappings()
                .one_or_none()
            )
            rows: dict[str, Mapping[str, Any]] = {
                row["class"]: dict(row)
                for row in connection.execute(
                    text(
                        "SELECT *,enabled AND clock_timestamp()>=starts_at AND "
                        "clock_timestamp()<ends_at AS open FROM control.restore_enablements"
                    )
                ).mappings()
            }
            # After a second loss, only the slot has the last revision of the lost agent.
            revisions = {
                slot: int(revision)
                for slot, revision in connection.execute(
                    text(
                        "SELECT slot,revision FROM control.activation_slots "
                        "WHERE slot IN ('policy','limits') ORDER BY slot"
                    )
                )
            }
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None
    if state is None:
        return {"restored": False}
    classes: dict[str, Any] = {}
    for name in get_args(RestoredClass):
        row = rows.get(name)
        open_now = row is not None and row["open"]
        classes[name] = {
            "open": open_now
            and all(rows.get(needed, {}).get("open", False) for needed in NEEDS[name]),
            "revision": 0 if row is None else row["revision"],
            "endsAt": row["ends_at"].isoformat() if row is not None and open_now else None,
        }
    return {
        "restored": True,
        "restoreId": str(state["restore_id"]),
        "closedEpoch": state["closed_epoch"],
        "headSequence": state["head_sequence"],
        "activationRevisions": {"policy": 0, "limits": 0} | revisions,
        "classes": classes,
    }


@dataclass(frozen=True)
class _Row:
    restored: RestoredClass
    epoch: int
    sequence: int
    head: str
    policy: UUID | None


class RestoredClassWatcher:
    """Close a class when its evidence ends. This object can never open one."""

    def __init__(
        self,
        store: ControlStore,
        live: LiveChecks,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Start each limit now: an earlier process leaves no evidence to this one."""
        self.store, self.live, self.clock = store, live, clock
        self._answered: dict[tuple[RestoredClass, str], float] = {}

    def watch_due(self) -> None:
        """Repeat the checks of each open class, without an SQL transaction during a call."""
        now = self.clock()
        try:
            rows = self._rows()
        except SQLAlchemyError:
            # Without the database there is no gate row to read, so no work can start.
            raise ServiceFault("storage_unavailable") from None
        open_classes = {row.restored for row in rows}
        self._answered = {
            key: value for key, value in self._answered.items() if key[0] in open_classes
        }
        if not rows:
            return
        custody = self._ask(self.live.custody)
        member = (
            self._ask(self.live.membership)
            if any(_needs(row.restored, "exchange") for row in rows)
            else None
        )
        launcher = (
            self._ask(self.live.launcher)
            if any(_needs(row.restored, "execute") for row in rows)
            else None
        )
        ended: set[RestoredClass] = set()
        for row in rows:
            answers: dict[str, Any] = {"custody": custody}
            if _needs(row.restored, "exchange"):
                answers["membership"] = member
            if _needs(row.restored, "execute"):
                answers["launcher"] = launcher
            if self._ended(row, answers, now):
                ended.add(row.restored)
        if isinstance(custody, JournalCheckpoint):
            with self.store.pools.control.begin() as connection:
                for row in rows:
                    if row.restored not in ended and self._contradicted(connection, row, custody):
                        ended.add(row.restored)
        if ended:
            closed = ended.union(*(dependents(name) for name in ended))
            # The second transaction closes a class that an enable opened during the first.
            for _ in range(2):
                with self.store.pools.control.begin() as connection:
                    _patient(connection)
                    for name in sorted(closed):
                        close_restored_class(connection, name)

    @staticmethod
    def _ask(question: Callable[[], Any]) -> Any:
        try:
            return question()
        except ServiceFault as error:
            return error
        except OSError, ValueError:
            return ServiceFault("restored_check_unavailable")

    def _rows(self) -> list[_Row]:
        with self.store.pools.control.begin() as connection:
            require_schema(connection, runtime=True)
            return [
                _Row(*row)
                for row in connection.execute(
                    text(
                        "SELECT class,epoch,head_sequence,head_sha256,policy_activation_id "
                        "FROM control.restore_enablements WHERE enabled "
                        "AND clock_timestamp()<ends_at"
                    )
                )
            ]

    def _ended(self, row: _Row, answers: Mapping[str, Any], now: float) -> bool:
        for name, answer in answers.items():
            key = (row.restored, name)
            if not isinstance(answer, ServiceFault):
                self._answered[key] = now
            elif answer.code in _DENIALS or (
                self.clock() - self._answered.setdefault(key, now) >= WATCH_SECONDS
            ):
                return True
        return False

    @staticmethod
    def _contradicted(connection: Connection, row: _Row, checkpoint: JournalCheckpoint) -> bool:
        if (
            checkpoint.epoch != row.epoch
            or checkpoint.headSequence < row.sequence
            or (checkpoint.headSequence == row.sequence and checkpoint.headHash != row.head)
        ):
            return True
        try:
            _require_epoch(connection, checkpoint)
            _require_scopes(connection, checkpoint, required_scopes(row.restored))
            _require_owner(connection)
            if row.policy is not None and _policy(connection) != row.policy:
                raise ServiceFault("restored_policy_changed", 409)
        except ServiceFault as error:
            if error.code not in _DENIALS:
                raise
            return True
        return False
