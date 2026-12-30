"""Bind typed accounting changes to independent intent and terminal custody."""

from __future__ import annotations

import hashlib
import os
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import nullcontext
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, LiteralString
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.locked_reads import read_locked
from mycelial.services.recovery_accounting_change_types import (
    AccountingChangePlan,
    AccountingFamily,
    AccountingOperation,
    AccountingState,
    QuotaAccountingState,
)
from mycelial.services.recovery_journal import (
    AccountingChangeCapsule,
    AccountingChangeIntent,
    AppendReceipt,
    ClientProfile,
    JournalClient,
    TransactionState,
    accounting_change_binding,
    accounting_change_entity,
    accounting_change_transaction_id,
    authority_completion_hash,
    canonical,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import quota_attempts
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    retained_head,
)
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

RELAY_BYTES = 32_768
MAX_RELAYS = 4096
# A reclaim must still record its release when the table is at its row cap.
RELEASE_RELAYS = 16
MAX_PUBLICATION_BATCH = 16
# Each reclaim adds its own relay, and a request that arrives before that relay is
# published is told to try again. So wait for a full batch: at most 1 MiB is held.
MIN_RECLAIM_RELAYS = 32
CUSTODY_SECONDS = 2.0
AuthenticatedRelay = tuple[RowMapping, AccountingChangeCapsule]
_RELAY_FINGERPRINT = "encode(sha256(convert_to(to_jsonb(retained)::text,'UTF8')),'hex')"


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    digest: str

    def transaction(self, plan: AccountingChangePlan) -> str:
        return self.transaction_of(plan.changeId)

    def transaction_of(self, change: str) -> str:
        """Derive the custody transaction of one change from its key alone."""
        value = self.value
        return accounting_change_transaction_id(
            value.authorityRef,
            value.streamId,
            value.identity_epoch,
            value.serviceId,
            value.keyId,
            change,
        )


@dataclass(frozen=True)
class PreparedAccounting:
    """Keep the authenticated intent or the explicitly unresolved mandatory change."""

    plan: AccountingChangePlan
    profile: _Profile | None
    receipt: AppendReceipt | None
    mandatory: bool
    # Set while an ordinary quota change waits for its reservation.
    intent: AccountingChangeIntent | None = None


@dataclass(frozen=True)
class AggregateProof:
    """Pin verified release rows and their profile until the owning admission lock."""

    profile_sha256: str
    rows_sha256: str


@dataclass(frozen=True)
class _Relay:
    capsule: AccountingChangeCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _closing(intent: AppendReceipt, plan: AccountingChangePlan) -> AccountingChangeCapsule:
    """Build the one capsule that closes a quota reservation without a SQL change."""
    if not isinstance(plan.before, QuotaAccountingState):
        raise ServiceFault("journal_invalid_request", 400)
    return AccountingChangeCapsule(
        intentHash=intent.recordHash, plan=plan, after=plan.before.closing()
    )


def _closed(retained: Any) -> bool:
    """Recognize a closed quota reservation by the signed hash of its completion."""
    if not isinstance(retained, TransactionState) or retained.terminalReceipt is None:
        return False
    plan = retained.accountingPlan
    return (
        plan is not None
        and plan.proposal is None
        and isinstance(plan.before, QuotaAccountingState)
        and retained.terminalReceipt.completionSha256
        == authority_completion_hash(_closing(retained.intentReceipt, plan))
    )


class AccountingCapture:
    """Capture owning SQL mutations without conferring live or restored authority."""

    def __init__(self, store: ControlStore) -> None:
        """Use the source role and profile from the installed service."""
        self.store = store

    def active(self, connection: Connection) -> bool:
        """Keep a previously enrolled or degraded source fail-closed after restart."""
        if self.store.settings.recovery_accounting_journal_profile is not None:
            return True
        return bool(
            read_locked(
                connection,
                "SELECT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment) "
                "OR EXISTS(SELECT FROM control.recovery_accounting_gaps) AS active",
                {},
            )[0]["active"]
        )

    def enroll(self) -> None:
        """Pin the configured producer before an installed service accepts work."""
        with self.store.pools.control.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self._profile(connection, enroll=True)

    def _profile(self, connection: Connection, *, enroll: bool = False) -> _Profile:
        settings = self.store.settings
        configured = settings.recovery_accounting_journal_profile
        if configured is None:
            raise ServiceFault("journal_profile_required")
        path = Path(configured)
        try:
            profile = ClientProfile.model_validate(protected_json(path, 65_536))
        except OSError, TypeError, ValueError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        actual = connection.execute(
            text("""
            SELECT kind,instance_id::text,owner_id::text,network_id::text,current_user
            FROM control.instance WHERE singleton
        """)
        ).one()
        if (
            tuple(actual[:4])
            != (settings.kind, settings.instance_id, settings.owner_id, settings.network_id)
            or (profile.authorityRef.kind, profile.authorityRef.id) != tuple(actual[:2])
            or profile.custodianUid == os.getuid()
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        digest = hashlib.sha256(canonical(profile)).hexdigest()
        pin = (digest, actual[4], os.getuid())
        if enroll:
            connection.execute(
                text("""
                    INSERT INTO control.recovery_accounting_changes_enrollment
                        (profile_sha256,database_role,source_uid)
                    VALUES (:digest,:role,:uid) ON CONFLICT DO NOTHING
                """),
                {"digest": digest, "role": actual[4], "uid": os.getuid()},
            )
        recorded = connection.execute(
            text("""
            SELECT profile_sha256,database_role,source_uid
            FROM control.recovery_accounting_changes_enrollment WHERE singleton
        """)
        ).one_or_none()
        if recorded is not None and tuple(recorded) != pin:
            raise ServiceFault("journal_identity_mismatch", 403)
        return _Profile(path, profile, digest)

    @staticmethod
    def _scope(family: AccountingFamily, subject: UUID) -> dict[str, Any]:
        return {"family": family, "subject": subject}

    def _gap(self, connection: Connection, family: AccountingFamily, subject: UUID) -> bool:
        """Check whether a committed change of this subject has no relay."""
        return bool(
            connection.execute(
                text("""
                    SELECT EXISTS(SELECT FROM control.recovery_accounting_gaps
                        WHERE family=:family AND subject=:subject)
                """),
                self._scope(family, subject),
            ).scalar_one()
        )

    def pending(self, connection: Connection, family: AccountingFamily, subject: UUID) -> bool:
        """Check whether an owning change still needs proof or reconciliation."""
        return bool(
            connection.execute(
                text("""
                SELECT EXISTS(SELECT FROM control.recovery_accounting_gaps
                    WHERE family=:family AND subject=:subject)
                OR EXISTS(SELECT FROM control.recovery_accounting_changes
                    WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL)
            """),
                self._scope(family, subject),
            ).scalar_one()
        )

    def require(self, connection: Connection, family: AccountingFamily, subject: UUID) -> None:
        """Require authenticated terminal proof before using fresh authority."""
        if not self.active(connection):
            return
        if self.pending(connection, family, subject):
            raise ServiceFault("journal_capture_pending")
        profile = self._profile(connection)
        latest = (
            connection.execute(
                text("""
                SELECT change_id,family,subject,profile_sha256,capsule,intent_receipt,
                    terminal_receipt
                FROM control.recovery_accounting_changes WHERE family=:family AND subject=:subject
                ORDER BY ordinal DESC LIMIT 1
            """),
                self._scope(family, subject),
            )
            .mappings()
            .one_or_none()
        )
        if latest is not None:
            self._validate_relay(latest, profile)
        elif family == "goals":
            # A finished goal has a marker and not a relay (ticket 62).
            retained_head(
                connection,
                "accounting_change",
                subject,
                profile.value,
                lambda key: profile.transaction_of(str(key)),
            )

    def prepare_aggregate(
        self,
        selection: LiteralString,
        verify: Callable[[Iterable[AuthenticatedRelay]], None],
    ) -> AggregateProof | ServiceFault | None:
        """Verify an owner-authorized aggregate without the shared storage lock."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                if not self.active(connection):
                    return None
                profile = self._profile(connection)
                digest = hashlib.sha256()

                def authenticate(retained: Iterable[RowMapping]) -> Iterator[AuthenticatedRelay]:
                    for index, row in enumerate(retained):
                        if index >= MAX_RELAYS:
                            raise ServiceFault("journal_capacity_exceeded", 429)
                        if row["terminal_receipt"] is None:
                            raise ServiceFault("journal_capture_pending")
                        digest.update(row["proof_row_sha256"].encode("ascii"))
                        yield row, self._validate_relay(row, profile).capsule

                # The selection is a fixed owning-module SQL relation. Compute
                # fingerprints in PostgreSQL so the locked check compares the same bytes.
                with connection.execute(
                    text(f"""
                        SELECT retained.*, {_RELAY_FINGERPRINT} AS proof_row_sha256
                        FROM ({selection}) AS retained ORDER BY retained.ordinal
                    """),  # noqa: S608 -- fixed owning-module SQL only.
                    {"limit": MAX_RELAYS + 1},
                    execution_options={"yield_per": 16},
                ) as result:
                    verify(authenticate(result.mappings()))
                return AggregateProof(profile.digest, digest.hexdigest())
        except ServiceFault as error:
            # Raise only for fresh admission. A concurrent exact retry needs
            # its own proof, even if the aggregate contains an invalid release.
            return ServiceFault(error.code, error.status)
        except SQLAlchemyError:
            return ServiceFault("storage_unavailable")

    def require_aggregate(
        self,
        connection: Connection,
        selection: LiteralString,
        proof: AggregateProof | ServiceFault | None,
    ) -> None:
        """Check the exact selected source rows and profile under the owning lock."""
        if isinstance(proof, ServiceFault):
            raise proof
        if proof is None and not self.active(connection):
            return
        if proof is None or self._profile(connection).digest != proof.profile_sha256:
            raise ServiceFault("journal_capture_pending")
        live = connection.execute(
            text(f"""
                SELECT encode(sha256(convert_to(coalesce(string_agg(
                    {_RELAY_FINGERPRINT},'' ORDER BY retained.ordinal),''),'UTF8')),'hex')
                FROM ({selection}) AS retained
            """),  # noqa: S608 -- fixed owning-module SQL only.
            {"limit": MAX_RELAYS + 1},
        ).scalar_one()
        if live != proof.rows_sha256:
            raise ServiceFault("journal_capture_pending")

    def prepare(
        self,
        connection: Connection,
        operation: AccountingOperation,
        subject: UUID,
        key: UUID,
        before: AccountingState | None,
        *,
        mandatory: bool = False,
        request_sha256: str | None = None,
        owner_operation: UUID | None = None,
        proposal: AccountingState | None = None,
        deadline: float | None = None,
        release: bool = False,
        defer: bool = False,
    ) -> PreparedAccounting | None:
        """Reserve under the caller's owner lock with a short custody deadline.

        With ``defer``, make every local check now, and let ``reserve`` ask custody.
        """
        if not self.active(connection):
            return None
        from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE, QuotaOwner

        transaction = connection.info.get(QUOTA_CAPTURE)
        custody_deadline = time.monotonic() + 0.75
        if transaction is not None:
            if not defer:
                custody_deadline = min(custody_deadline, transaction.custody_deadline())
            if operation not in {"storage_adjustment", "publisher_adjustment"}:
                transaction.bind(QuotaOwner(key, request_sha256))
        if deadline is not None:
            custody_deadline = min(custody_deadline, deadline)
        try:
            plan = AccountingChangePlan(
                operation=operation,
                changeId=str(key),
                subjectId=str(subject),
                requestSha256=request_sha256,
                ownerOperationId=None if owner_operation is None else str(owner_operation),
                before=before,
                proposal=proposal,
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        try:
            if time.monotonic() >= custody_deadline:
                raise ServiceFault("journal_unavailable")
            if not mandatory:
                self.require(connection, plan.family, subject)
            if connection.execute(
                text("SELECT count(*) FROM control.recovery_accounting_changes")
            ).scalar_one() >= MAX_RELAYS + (RELEASE_RELAYS if release else 0):
                raise ServiceFault("journal_capacity_exceeded", 429)
            profile = self._profile(connection, enroll=True)
            intent = AccountingChangeIntent(
                transactionId=profile.transaction(plan),
                bindingSha256=accounting_change_binding(plan),
                scopes=["accounting"],
                entities=[accounting_change_entity(plan)],
                plan=plan,
            )
            if proposal is not None:
                with JournalClient(profile.path, deadline=custody_deadline) as client:
                    original = self._original_proposal(client, intent)
                if original is not None:
                    return PreparedAccounting(original[0], profile, original[1], mandatory)
            if defer:
                return PreparedAccounting(plan, profile, None, mandatory, intent)
            plan, receipt = self._reserve(
                connection, profile, intent, custody_deadline, mandatory=mandatory
            )
            return PreparedAccounting(plan, profile, receipt, mandatory)
        except ServiceFault, OSError:
            if not mandatory:
                raise
            return PreparedAccounting(plan, None, None, True)

    def reserve(
        self, connection: Connection, prepared: PreparedAccounting, deadline: float
    ) -> PreparedAccounting:
        """Reserve a deferred ordinary change, or refuse the owning transaction."""
        if prepared.profile is None or prepared.intent is None:
            raise ServiceFault("journal_invalid_request", 400)
        if time.monotonic() >= deadline:
            raise ServiceFault("journal_unavailable")
        try:
            plan, receipt = self._reserve(
                connection,
                prepared.profile,
                prepared.intent,
                min(deadline, time.monotonic() + 0.75),
                mandatory=prepared.mandatory,
            )
        except OSError:
            raise ServiceFault("journal_unavailable") from None
        return replace(prepared, plan=plan, receipt=receipt, intent=None)

    def confirm(self, prepared: PreparedAccounting, deadline: float) -> PreparedAccounting:
        """Check that an earlier reservation is still open before SQL depends on it."""
        if prepared.profile is None or prepared.receipt is None:
            raise ServiceFault("journal_invalid_request", 400)
        try:
            with JournalClient(prepared.profile.path, deadline=deadline) as client:
                retained = client.read_transaction(prepared.receipt.transactionId)
            if retained.terminalReceipt is not None:
                raise ServiceFault("journal_capture_pending")
        except ServiceFault, OSError:
            if not prepared.mandatory:
                raise ServiceFault("journal_capture_pending") from None
            return replace(prepared, profile=None, receipt=None)
        return prepared

    def _reserve(
        self,
        connection: Connection,
        profile: _Profile,
        intent: AccountingChangeIntent,
        deadline: float,
        *,
        mandatory: bool,
    ) -> tuple[AccountingChangePlan, AppendReceipt]:
        """Reserve once, and let a quota change finish an interrupted change before it.

        Custody allows one pending quota owner. An earlier owner may have committed
        and released the storage lock, but not published yet. An ordinary change is
        then refused and retried. A mandatory change can't be refused: it would leave
        a permanent gap although custody works. It completes the committed quota relays
        in custody, within its own deadline, and reserves again.

        This only reads on the caller's connection. The control pool has one
        connection, which a stop command may already hold. The earlier owner still
        records its receipt itself, because custody returns the same one again.

        An earlier owner may also have ended without a SQL commit. Any quota change
        closes such a reservation, and reserves again (ticket 66).
        """
        try:
            return self._reserve_attempt(profile, intent, deadline)
        except ServiceFault as error:
            if error.code != "journal_capture_pending":
                raise
            if mandatory:
                self._finish_committed(connection, deadline)
            elif not self._close_interrupted(connection, profile, intent.plan.family, deadline):
                raise
        try:
            return self._reserve_attempt(profile, intent, deadline)
        except ServiceFault as error:
            if (
                not mandatory
                or error.code != "journal_capture_pending"
                or not self._close_interrupted(connection, profile, intent.plan.family, deadline)
            ):
                raise
        return self._reserve_attempt(profile, intent, deadline)

    @staticmethod
    def _reserve_attempt(
        profile: _Profile, intent: AccountingChangeIntent, deadline: float
    ) -> tuple[AccountingChangePlan, AppendReceipt]:
        """Reserve with the first identity that no other change has closed."""
        with JournalClient(profile.path, deadline=deadline) as client:
            for change in quota_attempts(UUID(intent.plan.changeId)):
                plan = intent.plan.model_copy(update={"changeId": str(change)})
                current = AccountingChangeIntent(
                    transactionId=profile.transaction(plan),
                    bindingSha256=accounting_change_binding(plan),
                    scopes=intent.scopes,
                    entities=[accounting_change_entity(plan)],
                    plan=plan,
                )
                try:
                    return plan, client.reserve_accounting_change(current)
                except ServiceFault as error:
                    if (
                        error.code != "journal_conflict"
                        or not isinstance(plan.before, QuotaAccountingState)
                        or not _closed(client.read_transaction(current.transactionId))
                    ):
                        raise
        raise ServiceFault("journal_capacity_exceeded", 429)

    def _close_interrupted(
        self, connection: Connection, profile: _Profile, family: AccountingFamily, deadline: float
    ) -> bool:
        """Close this source's open quota reservations that have no SQL change.

        Each reservation is made under the storage lock, and its relay commits in the
        same transaction. So a reservation without a relay or a gap, seen while this
        transaction holds that lock, belongs to a transaction that has ended. An open
        retention refund is excluded: SQL holds its fixed identity, and its job tries
        again until it is complete.
        """
        if family not in {"storage_usage", "publication_usage"}:
            return False
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        closed = False
        with JournalClient(profile.path, deadline=deadline) as client:
            # One owner can hold 16 changes, as in ``QuotaCaptureTransaction``.
            for _ in range(16):
                try:
                    retained = client.read_open_quota()
                except ServiceFault as error:
                    if error.code == "journal_not_found":
                        break
                    return False
                plan = retained.accountingPlan
                if (
                    plan is None
                    or plan.proposal is not None
                    or not isinstance(plan.before, QuotaAccountingState)
                    or self._gap(connection, plan.family, UUID(plan.subjectId))
                    or not self.absent(connection, UUID(plan.changeId))
                ):
                    return False
                client.commit_intent(retained.intentReceipt, _closing(retained.intentReceipt, plan))
                closed = True
        return closed

    def _finish_committed(self, connection: Connection, deadline: float) -> None:
        """Complete the committed quota relays in custody, for a mandatory change."""
        keys = connection.execute(
            text("""
                SELECT change_id FROM control.recovery_accounting_changes
                WHERE terminal_receipt IS NULL
                AND family IN ('storage_usage','publication_usage')
                ORDER BY ordinal LIMIT :limit
            """),
            {"limit": MAX_PUBLICATION_BATCH},
        ).scalars()
        for key in keys.all():
            earlier = self._load_exact(connection, key)
            if earlier is not None and earlier[1].terminal is None:
                with JournalClient(earlier[0].path, deadline=deadline) as client:
                    client.commit_intent(earlier[1].intent, earlier[1].capsule)

    @staticmethod
    def _original_proposal(
        client: JournalClient, intent: AccountingChangeIntent
    ) -> tuple[AccountingChangePlan, AppendReceipt] | None:
        """Recover the first clocks and IDs after an interrupted pre-SQL transition."""
        try:
            retained = client.read_transaction(intent.transactionId)
        except ServiceFault as error:
            if error.code == "journal_not_found":
                return None
            raise
        if (
            not isinstance(retained, TransactionState)
            or retained.accountingPlan is None
            or retained.accountingPlan.proposal is None
            or retained.accountingPlan.model_dump(exclude={"proposal"})
            != intent.plan.model_dump(exclude={"proposal"})
            or retained.terminalReceipt is not None
        ):
            raise ServiceFault("journal_conflict", 409)
        return retained.accountingPlan, retained.intentReceipt

    def reserved(self, connection: Connection, key: UUID, *, deadline: float) -> bool:
        """Ask custody whether this change still has an open reservation."""
        retained = self._last_attempt(self._profile(connection), key, deadline)
        if retained is None:
            return False
        if retained[1].terminalReceipt is not None:
            raise ServiceFault("journal_conflict", 409)
        return True

    @staticmethod
    def _last_attempt(
        profile: _Profile, key: UUID, deadline: float
    ) -> tuple[UUID, TransactionState] | None:
        """Read the change that custody holds for this charge, past its closed attempts."""
        with JournalClient(profile.path, deadline=deadline) as client:
            for change in quota_attempts(key):
                try:
                    retained = client.read_transaction(profile.transaction_of(str(change)))
                except ServiceFault as error:
                    if error.code == "journal_not_found":
                        return None
                    raise
                if not isinstance(retained, TransactionState):
                    raise ServiceFault("journal_identity_mismatch", 403)
                if not _closed(retained):
                    return change, retained
        return None

    def retain_gap(
        self, connection: Connection, family: AccountingFamily, subject: UUID, key: UUID
    ) -> None:
        """Keep an unresolved mandatory change visible after the source commits."""
        from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE

        connection.execute(
            text("""
                INSERT INTO control.recovery_accounting_gaps(family,subject,first_change_id)
                VALUES(:family,:subject,:change) ON CONFLICT DO NOTHING
            """),
            self._scope(family, subject) | {"change": key},
        )
        transaction = connection.info.get(QUOTA_CAPTURE)
        if transaction is not None:
            transaction.mark_gap()

    def save(
        self,
        connection: Connection,
        prepared: PreparedAccounting | None,
        after: AccountingState,
        *,
        prepaid: bool = False,
    ) -> None:
        """Commit an immutable relay or durable gap within the owning transaction."""
        if prepared is None:
            return
        plan, profile, receipt = prepared.plan, prepared.profile, prepared.receipt
        values = self._scope(plan.family, UUID(plan.subjectId)) | {"change": UUID(plan.changeId)}
        if profile is None or receipt is None:
            self.retain_gap(connection, plan.family, UUID(plan.subjectId), UUID(plan.changeId))
            return
        try:
            capsule = AccountingChangeCapsule(intentHash=receipt.recordHash, plan=plan, after=after)
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        try:
            with connection.begin_nested() if prepared.mandatory else nullcontext():
                if not prepaid:
                    from mycelial.services.store import charge

                    charge(connection, RELAY_BYTES, 0, safety=prepared.mandatory, admission=False)
                connection.execute(
                    text("""
                        INSERT INTO control.recovery_accounting_changes
                            (change_id,family,subject,profile_sha256,mutation_xid,capsule,
                             intent_receipt)
                        VALUES(:change,:family,:subject,:digest,pg_current_xact_id()::text,
                            CAST(:capsule AS jsonb),CAST(:intent AS jsonb))
                    """),
                    values
                    | {
                        "digest": profile.digest,
                        "capsule": capsule.model_dump_json(),
                        "intent": receipt.model_dump_json(),
                    },
                )
        except ServiceFault, SQLAlchemyError:
            if not prepared.mandatory:
                raise
            self.retain_gap(connection, plan.family, UUID(plan.subjectId), UUID(plan.changeId))

    @staticmethod
    def _validate_relay(row: Any, profile: _Profile) -> _Relay:
        try:
            capsule = AccountingChangeCapsule.model_validate(row["capsule"])
            intent = AppendReceipt.model_validate(row["intent_receipt"])
            terminal = (
                None
                if row["terminal_receipt"] is None
                else AppendReceipt.model_validate(row["terminal_receipt"])
            )
        except ValidationError:
            raise ServiceFault("journal_capture_pending") from None
        verify_append_receipt(profile.value, intent)
        if (
            row["profile_sha256"] != profile.digest
            or str(row["change_id"]) != capsule.plan.changeId
            or row["family"] != capsule.plan.family
            or str(row["subject"]) != capsule.plan.subjectId
            or intent.phase != "intent"
            or intent.transactionId != profile.transaction(capsule.plan)
            or intent.recordHash != capsule.intentHash
            or intent.bindingSha256 != capsule.transition_binding()
        ):
            raise ServiceFault("journal_capture_pending")
        if terminal is not None:
            verify_append_receipt(profile.value, terminal)
            if (
                terminal.phase != "commit"
                or terminal.transactionId != intent.transactionId
                or terminal.bindingSha256 != intent.bindingSha256
                or terminal.completionSha256 != authority_completion_hash(capsule)
                or terminal.sequence <= intent.sequence
            ):
                raise ServiceFault("journal_capture_pending")
        return _Relay(capsule, intent, terminal)

    def _load(self, connection: Connection, key: UUID) -> tuple[_Profile, _Relay] | None:
        row = (
            connection.execute(
                text("""
                SELECT change_id,family,subject,profile_sha256,capsule,intent_receipt,
                    terminal_receipt
                FROM control.recovery_accounting_changes
                WHERE change_id=ANY(CAST(:changes AS uuid[]))
            """),
                {"changes": quota_attempts(key)},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        profile = self._profile(connection)
        return profile, self._validate_relay(row, profile)

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        """Publish a committed relay and never repeat the underlying mutation."""
        with self.store.pools.control.begin() as connection:
            result = self._load_exact(connection, key)
        if result is None or result[1].terminal is not None:
            return
        profile, relay = result
        with JournalClient(profile.path, deadline=deadline) as client:
            receipt = client.commit_intent(relay.intent, relay.capsule)
        with self.store.pools.control.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.recovery_accounting_changes
                    SET terminal_receipt=CAST(:receipt AS jsonb)
                    WHERE change_id=:change AND terminal_receipt IS NULL
                """),
                {
                    "change": UUID(relay.capsule.plan.changeId),
                    "receipt": receipt.model_dump_json(),
                },
            )
            stored = self._load(connection, key)
            # Another publisher may have stored this terminal first, and a reclaim
            # may then have deleted the relay. Only a published relay can go.
            if stored is not None and (stored[0] != profile or stored[1].terminal != receipt):
                raise ServiceFault("journal_capture_pending")

    def _load_exact(self, connection: Connection, key: UUID) -> tuple[_Profile, _Relay] | None:
        result = self._load(connection, key)
        if (
            result is None
            and connection.execute(
                text(
                    "SELECT 1 FROM control.recovery_accounting_gaps "
                    "WHERE first_change_id=ANY(CAST(:keys AS uuid[])) LIMIT 1"
                ),
                {"keys": quota_attempts(key)},
            ).scalar_one_or_none()
            is not None
        ):
            raise ServiceFault("journal_capture_pending")
        return result

    def require_change(self, connection: Connection, key: UUID, *, required: bool = False) -> None:
        """Verify a retained change before exposing its result or permit legacy state.

        A required relay that is absent may have been reclaimed (ticket 62). Only
        the custodian's committed transaction for this exact key then proves it.
        """
        if not required and not self.active(connection):
            return
        result = self._load_exact(connection, key)
        if result is not None:
            if result[1].terminal is None:
                raise ServiceFault("journal_capture_pending")
        elif required and not self._committed(connection, key):
            raise ServiceFault("journal_capture_pending")

    @staticmethod
    def absent(connection: Connection, key: UUID) -> bool:
        """Report whether no local relay holds this change, published or not."""
        return not connection.execute(
            text(
                "SELECT EXISTS(SELECT FROM control.recovery_accounting_changes "
                "WHERE change_id=ANY(CAST(:changes AS uuid[])))"
            ),
            {"changes": quota_attempts(key)},
        ).scalar_one()

    def _committed(self, connection: Connection, key: UUID) -> bool:
        """Ask custody for the signed terminal of one change that has no local relay."""
        profile = self._profile(connection)
        found = self._last_attempt(profile, key, time.monotonic() + CUSTODY_SECONDS)
        if found is None:
            return False
        change, retained = found
        transaction = profile.transaction_of(str(change))
        if (
            retained.accountingPlan is None
            or retained.accountingPlan.changeId != str(change)
            or retained.terminalReceipt is None
            or retained.terminalReceipt.phase != "commit"
            or retained.terminalReceipt.transactionId != transaction
        ):
            return False
        verify_append_receipt(profile.value, retained.terminalReceipt)
        return True

    def publish_scope(self, family: AccountingFamily, subject: UUID) -> None:
        """Resume a bounded set of committed but unacknowledged source changes."""
        with self.store.pools.control.begin() as connection:
            keys = (
                connection.execute(
                    text("""
                    SELECT change_id FROM control.recovery_accounting_changes
                    WHERE family=:family AND subject=:subject AND terminal_receipt IS NULL
                    ORDER BY ordinal LIMIT :limit
                """),
                    self._scope(family, subject) | {"limit": MAX_PUBLICATION_BATCH},
                )
                .scalars()
                .all()
            )
        deadline = time.monotonic() + 5
        for key in keys:
            self.publish(key, deadline=deadline)

    @staticmethod
    def publish_after_commit(connection: Connection, key: UUID) -> None:
        """Schedule a nested owning relay on the actual runtime transaction."""
        from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE

        transaction = connection.info.get(QUOTA_CAPTURE)
        if transaction is not None:
            transaction.publish(key)

    def publish_due(self) -> None:
        """Resume source relays after interruption without retrying the source mutation."""
        with self.store.pools.control.begin() as connection:
            keys = (
                connection.execute(
                    text("""
                SELECT change_id FROM control.recovery_accounting_changes
                WHERE terminal_receipt IS NULL ORDER BY ordinal LIMIT :limit
            """),
                    {"limit": MAX_PUBLICATION_BATCH},
                )
                .scalars()
                .all()
            )
        deadline = time.monotonic() + 5
        for key in keys:
            self.publish(key, deadline=deadline)


# The one relay that is left of a finished goal, as in ``control.reclaim_relay_rows``.
_FINISHED = """
    (c.family='goals'
    AND EXISTS(SELECT FROM control.goals o WHERE o.goal_id=c.subject
        AND o.record->>'lifecycle' IN ('achieved','failed','cancelled','expired')
        AND o.record->>'lifecycle'=coalesce(
            c.capsule#>>'{after,goal,lifecycle}',c.capsule#>>'{after,lifecycle}'))
    AND NOT EXISTS(SELECT FROM control.plan_steps t
        JOIN control.plan_runs r ON r.attempt_id=t.attempt_id
        WHERE r.goal_id=c.subject AND NOT t.released)
    AND NOT EXISTS(SELECT FROM control.recovery_accounting_changes o
        WHERE o.family=c.family AND o.subject=c.subject AND o.change_id<>c.change_id)
    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
        WHERE s.relay_kind='accounting_change' AND s.subject=c.subject))
"""


class AccountingRelays:
    """Offer superseded accounting relays to the reclaimer (ticket 62)."""

    kind: RelayKind = "accounting_change"

    def __init__(self, capture: AccountingCapture) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._capture = capture

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published relays that a later published relay replaced.

        The latest published relay of each subject stays. Only a finished goal
        without a held step ends: a marker replaces the one relay that is left of
        it. A relay also stays while an action or an open retention refund names
        it, or while its subject has a gap or an earlier unpublished relay. A
        goal relay is offered only together with every earlier relay of that
        goal. A page below ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if not self._capture.active(connection):
            return RelayPage(Path(), (), None)
        profile = self._capture._profile(connection)
        rows = (
            connection.execute(
                text(f"""
                    SELECT change_id,ordinal,family,subject,profile_sha256,capsule,
                        intent_receipt,terminal_receipt,{_FINISHED} AS seals,
                        CASE WHEN c.family='goals' THEN (
                            SELECT count(*) FROM control.recovery_accounting_changes e
                            WHERE e.family=c.family AND e.subject=c.subject
                                AND e.ordinal<c.ordinal) ELSE 0 END AS earlier
                    FROM control.recovery_accounting_changes c
                    WHERE c.ordinal>:after
                        AND c.terminal_receipt IS NOT NULL
                        AND ({_FINISHED} OR EXISTS(
                            SELECT FROM control.recovery_accounting_changes n
                            WHERE n.family=c.family AND n.subject=c.subject
                                AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL))
                        AND NOT EXISTS(SELECT FROM control.recovery_accounting_changes p
                            WHERE p.family=c.family AND p.subject=c.subject
                                AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
                        AND NOT EXISTS(SELECT FROM control.recovery_accounting_gaps g
                            WHERE g.family=c.family AND g.subject=c.subject)
                        AND NOT EXISTS(SELECT FROM control.recovery_action_changes a
                            WHERE a.capsule->>'quotaChangeId'=c.change_id::text)
                        AND NOT EXISTS(SELECT FROM control.retention_health h
                            WHERE h.quota_frozen_id=c.change_id OR h.quota_frozen_id::text=
                                c.capsule#>>'{{plan,ownerOperationId}}')
                    ORDER BY c.ordinal LIMIT :limit
                """),  # noqa: S608 -- fixed module predicate only.
                {"after": after, "limit": limit},
            )
            .mappings()
            .all()
        )
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        goals: dict[UUID, int] = {}
        for row in rows:
            if row["family"] == "goals":
                if goals.get(row["subject"], 0) != row["earlier"]:
                    continue  # An earlier relay is on another page: wait for a later scan.
                goals[row["subject"]] = row["earlier"] + 1
            relay = self._capture._validate_relay(row, profile)
            if relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            candidates.append(
                RelayCandidate(
                    row["change_id"],
                    row["ordinal"],
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES,
                    seals=row["seals"],
                )
            )
        cursor = int(rows[-1]["ordinal"]) if len(rows) == limit else None
        return RelayPage(profile.path, tuple(candidates), cursor)
