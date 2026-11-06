"""Cache only configured issuer keys with bounded refresh, freshness and revocation."""

from __future__ import annotations

import ssl
import threading
import time
from collections.abc import Callable

import httpx2
from joserfc.errors import JoseError
from joserfc.jwk import RSAKey

from mycelial.identity._http import IdentityHttp
from mycelial.identity.models import IdentityDenied, IdentityUnavailable, IssuerProfile


class TrustedIssuerKeys:
    """Single-flight trusted JWKS refresh; caller-controlled URLs never select trust."""

    def __init__(
        self,
        profile: IssuerProfile,
        *,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Use only the registered JWKS endpoint with monotonic freshness accounting."""
        self.profile = profile
        self._http = IdentityHttp(tls, transport)
        self._clock = clock
        self._lock = threading.Lock()
        self._keys: dict[str, RSAKey] = {}
        self._revoked: set[str] = set()
        self._last_attempt = float("-inf")
        self._last_success = float("-inf")

    def close(self) -> None:
        """Close this cache's HTTP pool."""
        self._http.close()

    def revoke(self, kid: str) -> None:
        """Apply an explicit trusted revocation; its owning registry must persist it."""
        with self._lock:
            self._revoked.add(kid)
            self._keys.pop(kid, None)

    def warm(self) -> None:
        """Establish bounded trusted metadata for startup without inventing a key ID."""
        with self._lock:
            now = self._clock()
            if now - self._last_success >= 60 and now - self._last_attempt >= 60:
                self._last_attempt = now
                try:
                    self._refresh()
                    self._last_success = now
                except IdentityDenied as error:
                    if not self._keys or now - self._last_success >= 300:
                        raise IdentityUnavailable(str(error)) from None
            if not self._keys or now - self._last_success >= 300:
                raise IdentityUnavailable("issuer_key_unavailable")

    def get(self, kid: str) -> RSAKey:
        """Refresh at most once per 60s and deny keys older than 300s."""
        with self._lock:
            now = self._clock()
            if kid in self._revoked:
                raise IdentityDenied("issuer_key_revoked")
            due = kid not in self._keys or now - self._last_success >= 60
            if due and now - self._last_attempt >= 60:
                self._last_attempt = now
                try:
                    self._refresh()
                    self._last_success = now
                except IdentityDenied as error:
                    if kid not in self._keys or now - self._last_success >= 300:
                        raise IdentityUnavailable(str(error)) from None
            if now - self._last_success >= 300:
                raise IdentityUnavailable("issuer_key_unavailable")
            if kid not in self._keys:
                raise IdentityDenied("issuer_key_unavailable")
            return self._keys[kid]

    def _refresh(self) -> None:
        try:
            response = self._http.request("GET", self.profile.jwks_uri)
            values = response.data.get("keys")
            if response.status != 200 or not isinstance(values, list) or not 1 <= len(values) <= 32:
                raise IdentityDenied("invalid_issuer_keys")
            selected: dict[str, RSAKey] = {}
            for value in values:
                if not isinstance(value, dict):
                    raise IdentityDenied("invalid_issuer_keys")
                if any(field in value for field in ("d", "p", "q", "dp", "dq", "qi", "oth", "k")):
                    raise IdentityDenied("private_issuer_key_rejected")
                if value.get("kty") != "RSA" or value.get("use", "sig") != "sig":
                    continue
                if value.get("alg", "RS256") != "RS256":
                    continue
                kid = value.get("kid")
                if not isinstance(kid, str) or not kid or len(kid) > 256 or kid in selected:
                    raise IdentityDenied("invalid_issuer_key_id")
                key = RSAKey.import_key(value)
                if not 2048 <= key.public_key.key_size <= 4096:
                    raise IdentityDenied("invalid_issuer_key_size")
                if kid not in self._revoked:
                    selected[kid] = key
            if not selected:
                raise IdentityDenied("issuer_key_unavailable")
            self._keys = selected
        except JoseError, ValueError, TypeError:
            raise IdentityDenied("invalid_issuer_keys") from None
