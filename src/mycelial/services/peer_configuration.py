"""Load bounded operator-selected peer endpoints and fence the local outgoing identity."""

from __future__ import annotations

import ssl
import threading
from pathlib import Path
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.identity.models import IdentityUnavailable, VerifiedTrust
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.transport import issued_token_trust


class PeerAuthorityClients:
    """Keep recipient credentials and endpoints outside received offers and worker data."""

    def __init__(self, store: ControlStore) -> None:
        """Read one protected installed identity and at most 64 trusted HTTPS endpoints."""
        settings = store.settings
        if settings.peer_agent_profile is None or settings.peer_issuer is None:
            raise ServiceFault("peer_configuration_unavailable")
        self.store = store
        self.profile = load_agent_profile(Path(settings.peer_agent_profile))
        if (
            str(self.profile.agent_id) != settings.instance_id
            or str(self.profile.network_id) != settings.network_id
        ):
            raise ServiceFault("peer_identity_binding_mismatch")
        tls = ssl.create_default_context(cafile=settings.peer_ca_file)
        self.session = self.profile.token_client(tls)
        self.issuer = settings.peer_issuer
        self._lock = threading.Lock()
        self._trust: dict[str, VerifiedTrust] = {}
        self.clients = {
            UUID(agent): DisclosureClient(
                origin, UUID(agent), self.session, tls=tls, on_token=self.check_token
            )
            for agent, origin in settings.peer_authorities.items()
        }

    def check_token(self, token: str) -> None:
        """Recheck the exact outgoing profile and token public trust tuple before I/O."""
        trust = issued_token_trust(
            token, self.issuer, self.session.client_id, self.session.proof_key.thumbprint()
        )
        with self._lock:
            # Rotation cannot grow runtime memory without bound. Restart after
            # reviewing the provisioned identity if this conservative cap is hit.
            if trust.issuer_kid not in self._trust and len(self._trust) >= 8:
                raise ServiceFault("peer_identity_unavailable")
            self._trust[trust.issuer_kid] = trust
        with self.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self.assert_current(connection)

    def assert_current(self, connection: Connection) -> None:
        """Fence known local client/key/proof revocation again at durable input admission."""
        registered = connection.execute(
            text(
                "SELECT 1 FROM control.principals WHERE principal_id=:id AND enabled "
                "AND kind='agent' AND agent_id=:agent AND network_id=:network AND "
                "issuer=:issuer AND client_id=:client AND "
                "'peer:disclosure:read'=ANY(scopes) AND 'peer:disclosure:claim'=ANY(scopes)"
            ),
            {
                "id": self.profile.principal_id,
                "agent": self.profile.agent_id,
                "network": self.profile.network_id,
                "issuer": self.issuer,
                "client": self.profile.client_id,
            },
        ).scalar_one_or_none()
        if registered is None:
            raise ServiceFault("peer_identity_unavailable", 403)
        with self._lock:
            trusts = tuple(self._trust.values())
        if not trusts:
            raise ServiceFault("peer_identity_unavailable", 403)
        for trust in trusts:
            self.store.assert_trust(
                connection,
                trust.issuer,
                trust.issuer_kid,
                trust.client_id,
                trust.proof_thumbprint,
                assertion=self.session.assertion_key.thumbprint(),
            )

    def prepare_scope(self, scope: str) -> None:
        """Initialize outgoing token trust outside the caller's SQL transaction.

        A restarted service has no cached token trust. Its retained request must
        still pass the ordinary local scope/revocation check, rather than being
        declined merely because no earlier outgoing request warmed this process.
        Warm callers retain the locked check and the actual request's fresh token
        exchange; another exchange here would add no authority evidence.
        """
        with self._lock:
            if self._trust:
                return
        try:
            token = self.session.fetch_token(scope)
        except IdentityUnavailable:
            raise ServiceFault("temporarily_unavailable") from None
        self.check_token(token.value)

    def require_scope(self, connection: Connection, scope: str) -> None:
        """Fence a concrete outgoing operation against the local current maximum grant."""
        self.assert_current(connection)
        allowed = connection.execute(
            text("SELECT :scope=ANY(scopes) FROM control.principals WHERE principal_id=:id"),
            {"scope": scope, "id": self.profile.principal_id},
        ).scalar_one_or_none()
        if allowed is not True:
            raise ServiceFault("peer_identity_unavailable", 403)

    def close(self) -> None:
        """Close owned finite transports and credentials after service shutdown."""
        for client in self.clients.values():
            client.close()
        self.session.close()
