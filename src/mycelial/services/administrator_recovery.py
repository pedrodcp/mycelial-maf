"""Replace the lost administrator of a stopped network by an offline operator procedure.

The first transaction removes the old authority. A network without an enabled administrator
cannot start, so this fence stays after a crash. The replacement must then sign in with a
second factor, and the last transaction gives the authority to exactly this principal.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.human import ManagementProfile
from mycelial.services.database import create_pool, require_schema
from mycelial.services.schema_migration import lock_operator, require_stopped
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from mycelial.services.store import charge

ADMINISTRATOR_SCOPES = frozenset(
    {"openid", "network:membership:admin", "network:membership:verify"}
)
SIGN_IN_MAX_AGE_SECONDS = 300
type Reason = Literal["lost", "compromised"]


def administrator_status(database: DatabaseSettings) -> dict[str, Any]:
    """Show who holds the authority and each recorded change, without a change."""
    engine = create_pool(database, 1, control=False)
    try:
        with engine.begin() as connection:
            connection.execute(text("SET TRANSACTION READ ONLY"))
            require_schema(connection, runtime=False)
            _require_network(connection)
            return _status(connection)
    except SQLAlchemyError:
        raise ServiceFault("administrator_recovery_failed") from None
    finally:
        engine.dispose()


def recover_administrator(
    database: DatabaseSettings,
    settings: ServiceSettings,
    replacement: ManagementProfile,
    *,
    lost_administrator_id: UUID,
    reason: Reason,
    sign_in: Callable[[], int],
) -> dict[str, Any]:
    """Fence the old administrator, authenticate the new one, then reopen with that one.

    ``sign_in`` completes one real sign-in of exactly ``replacement`` and returns the time
    of that authentication. A failure after the fence keeps the network closed; repeat the
    call to continue. No old administrator can become the administrator again.
    """
    _require_profile(settings, replacement)
    engine = create_pool(database, 1, control=False)
    try:
        with engine.connect() as connection:
            with _change(connection, settings):
                lock_operator(connection)
                recovery = _fence(connection, replacement, lost_administrator_id, reason)
            # The sign-in has no open transaction. The session lock keeps other operators out.
            authenticated_at = sign_in()
            if not 0 <= time.time() + 5 - authenticated_at <= SIGN_IN_MAX_AGE_SECONDS + 5:
                raise ServiceFault("administrator_sign_in_too_old", 403)
            with _change(connection, settings):
                _restore(connection, replacement, recovery, authenticated_at)
                return _status(connection)
    except SQLAlchemyError:
        raise ServiceFault("administrator_recovery_failed") from None
    finally:
        engine.dispose()


def _require_profile(settings: ServiceSettings, replacement: ManagementProfile) -> None:
    """Accept only a sign-in that this network itself will trust later."""
    if settings.kind != "network":
        raise ServiceFault("network_operator_required", 400)
    if (
        replacement.principal.kind != "network_admin"
        or replacement.scopes != ADMINISTRATOR_SCOPES
        or replacement.principal.principal_id.version != 4
        or replacement.issuer not in [trust.profile() for trust in settings.trusts]
    ):
        raise ServiceFault("invalid_replacement_administrator", 400)


@contextmanager
def _change(connection: Connection, settings: ServiceSettings) -> Iterator[None]:
    """Open one transaction that waits for each older reader of the authority."""
    with connection.begin():
        connection.execute(text("SET LOCAL lock_timeout='10s'"))
        require_schema(connection, runtime=False)
        connection.exec_driver_sql(
            "LOCK TABLE control.network_authority,control.principals IN ACCESS EXCLUSIVE MODE"
        )
        if _require_network(connection) != UUID(settings.instance_id):
            raise ServiceFault("network_operator_required", 400)
        require_stopped(connection, "administrator_service_connected")
        yield


def _require_network(connection: Connection) -> UUID:
    kind, instance = connection.execute(text("SELECT kind,instance_id FROM control.instance")).one()
    if kind != "network":
        raise ServiceFault("network_operator_required", 400)
    return UUID(str(instance))


def _status(connection: Connection) -> dict[str, Any]:
    administrator, enabled = connection.execute(
        text(
            "SELECT a.administrator_id,p.enabled FROM control.network_authority a "
            "JOIN control.principals p ON p.principal_id=a.administrator_id"
        )
    ).one()
    rows = connection.execute(
        text("SELECT * FROM control.administrator_changes ORDER BY revision")
    ).mappings()
    changes = [
        {
            "revision": row["revision"],
            "recoveryId": str(row["recovery_id"]),
            "action": row["action"],
            "administratorId": str(row["administrator_id"]),
            "reasonCode": row["reason_code"],
            "operatorRole": row["operator_role"],
            "authenticatedAt": _instant(row["authenticated_at"]),
            "recordedAt": _instant(row["recorded_at"]),
        }
        for row in rows
    ]
    return {
        "administratorId": str(administrator),
        "authorityRevision": changes[-1]["revision"] if changes else 1,
        "state": "active" if enabled else "fenced",
        "changes": changes,
    }


def _instant(value: datetime | None) -> str | None:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z") if value else None


def _fence(
    connection: Connection, replacement: ManagementProfile, lost: UUID, reason: Reason
) -> UUID:
    """Take the authority from exactly the named administrator, or join an open recovery."""
    current = _status(connection)
    if current["administratorId"] != str(lost):
        raise ServiceFault("administrator_changed", 409)
    _require_new_identity(connection, replacement)
    if current["state"] == "fenced":
        if not current["changes"] or current["changes"][-1]["action"] != "fenced":
            # An operator disabled this principal in another way: that is not a recovery.
            raise ServiceFault("administrator_state_unknown", 409)
        return UUID(current["changes"][-1]["recoveryId"])
    recovery = uuid4()
    connection.execute(
        text("UPDATE control.principals SET enabled=false WHERE principal_id=:id"), {"id": lost}
    )
    _record(connection, recovery, "fenced", lost, reason, None)
    return recovery


def _require_new_identity(connection: Connection, replacement: ManagementProfile) -> None:
    """Refuse an identity that this network already knows in any role."""
    principal = replacement.principal
    known = connection.execute(
        text(
            "SELECT EXISTS(SELECT FROM control.principals WHERE principal_id=:id "
            "OR (issuer=:issuer AND subject=:subject)) "
            "OR EXISTS(SELECT FROM control.identity_revocations WHERE issuer=:issuer "
            "AND kind='client' AND reference=:client)"
        ),
        {
            "id": principal.principal_id,
            "issuer": principal.issuer,
            "subject": principal.subject,
            "client": principal.client_id,
        },
    ).scalar_one()
    if known:
        raise ServiceFault("replacement_already_known", 409)


def _restore(
    connection: Connection,
    replacement: ManagementProfile,
    recovery: UUID,
    authenticated_at: int,
) -> None:
    current = _status(connection)
    if (
        current["state"] != "fenced"
        or not current["changes"]
        or current["changes"][-1]["recoveryId"] != str(recovery)
    ):
        raise ServiceFault("administrator_changed", 409)
    _require_new_identity(connection, replacement)
    principal = replacement.principal
    record = {
        "principalId": str(principal.principal_id),
        "issuer": principal.issuer,
        "subject": principal.subject,
        "clientId": principal.client_id,
        "scopes": sorted(ADMINISTRATOR_SCOPES),
    }
    charge(connection, len(rfc8785.dumps(record)), 0, safety=True)
    connection.execute(
        text(
            "INSERT INTO control.principals"
            "(principal_id,issuer,subject,client_id,kind,scopes,enabled,network_id) "
            "SELECT :id,:issuer,:subject,:client,'network_admin',:scopes,true,network_id "
            "FROM control.instance"
        ),
        {
            "id": principal.principal_id,
            "issuer": principal.issuer,
            "subject": principal.subject,
            "client": principal.client_id,
            "scopes": sorted(ADMINISTRATOR_SCOPES),
        },
    )
    connection.execute(
        text("UPDATE control.network_authority SET administrator_id=:id"),
        {"id": principal.principal_id},
    )
    _record(
        connection,
        recovery,
        "restored",
        principal.principal_id,
        current["changes"][-1]["reasonCode"],
        datetime.fromtimestamp(authenticated_at, UTC),
    )


def _record(
    connection: Connection,
    recovery: UUID,
    action: Literal["fenced", "restored"],
    administrator: UUID,
    reason: Reason,
    authenticated_at: datetime | None,
) -> None:
    """Append one audit row; its number is the new authority revision."""
    charge(connection, 512, 0, safety=True)
    connection.execute(
        text(
            "INSERT INTO control.administrator_changes(revision,recovery_id,action,"
            "administrator_id,reason_code,operator_role,authenticated_at) "
            "SELECT coalesce(max(revision),1)+1,:recovery,:action,:administrator,:reason,"
            "session_user,:authenticated FROM control.administrator_changes"
        ),
        {
            "recovery": recovery,
            "action": action,
            "administrator": administrator,
            "reason": reason,
            "authenticated": authenticated_at,
        },
    )
