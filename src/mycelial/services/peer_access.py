"""Recheck stored peer role, scope, network and addressed receiver under the authority lock."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import require_schema
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore


def require_peer(
    store: ControlStore,
    connection: Connection,
    identity: AuthenticatedIdentity,
    scope: str,
    *,
    agent: str | None = None,
) -> UUID:
    """Authenticate transport first; this guard serializes current registry authority."""
    require_schema(connection, runtime=True)
    store.check_clock(connection)
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
    store.assert_identity_current(connection, identity)
    row = (
        connection.execute(
            text("SELECT * FROM control.principals WHERE principal_id=:id"),
            {"id": identity.principal_id},
        )
        .mappings()
        .one_or_none()
    )
    if (
        row is None
        or not row["enabled"]
        or row["kind"] != "agent"
        or scope not in row["scopes"]
        or row["agent_id"] is None
        or str(row["network_id"]) != store.settings.network_id
        or str(identity.receiver_id) != store.settings.instance_id
        or (agent is not None and str(row["agent_id"]) != agent)
    ):
        raise ServiceFault("forbidden", 403)
    return UUID(str(row["agent_id"]))
