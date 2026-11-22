"""Read explicit operator configuration and protected secret files without discovery."""

from __future__ import annotations

import os
import re
import ssl
import stat
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, Self
from urllib.parse import urlsplit
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from sqlalchemy import URL

from mycelial.identity import IssuerProfile
from mycelial.identity._wire import canonical_uri


class ServiceFault(Exception):
    """Expose a fixed safe code/status, never a backend exception or user content."""

    def __init__(self, code: str, status: int = 503) -> None:
        """Retain only a framework-selected error category."""
        super().__init__(code)
        self.code = code
        self.status = status


def _read_file(path: Path, limit: int, *, private: bool, integrity: bool = False) -> bytes:
    descriptor = -1
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError
        if integrity and (
            info.st_uid not in {0, os.getuid()} or stat.S_IMODE(info.st_mode) & 0o022
        ):
            raise ValueError
        if private and (
            info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) not in {0o400, 0o600}
        ):
            raise ValueError
        with os.fdopen(descriptor, "rb") as stream:
            descriptor = -1
            value = stream.read(limit + 1)
        if len(value) > limit:
            raise ValueError
        return value
    except OSError, ValueError:
        raise ServiceFault("unsafe_configuration_file") from None
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def read_secret(path: Path) -> str:
    """Read an owner-private regular secret file; reject symlinks and special files."""
    try:
        value = _read_file(path, 16384, private=True).decode("utf-8").rstrip("\n")
        if not value or "\x00" in value or "\n" in value or "\r" in value:
            raise ValueError
        return value
    except ValueError, UnicodeError:
        raise ServiceFault("invalid_secret_file") from None


class DatabaseSettings(BaseModel):
    """Require verified TLS for TCP PostgreSQL and external password references."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    host: str
    port: int = 5432
    name: str
    role: str
    password_file: str
    ca_file: str

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject socket/URL/options injection; production URLs are built structurally."""
        if not re.fullmatch(r"[A-Za-z0-9.:-]{1,253}", self.host) or not 1 <= self.port <= 65535:
            raise ValueError("invalid_database_host")
        if any(
            not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value) for value in (self.name, self.role)
        ):
            raise ValueError("invalid_database_identifier")
        return self

    def url(self) -> URL:
        """Keep passwords in a masking URL object, with libpq hostname verification."""
        return URL.create(
            "postgresql+psycopg",
            username=self.role,
            password=read_secret(Path(self.password_file)),
            host=self.host,
            port=self.port,
            database=self.name,
            query={"sslmode": "verify-full", "sslrootcert": self.ca_file},
        )


class TrustSettings(BaseModel):
    """Select only operator-configured issuer/JWKS/audience information."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    issuer: str
    jwks_uri: str
    audiences: list[str]
    ca_file: str | None = None
    peer_audience: str | None = None

    def profile(self) -> IssuerProfile:
        """Build the existing exact identity trust profile."""
        return IssuerProfile(self.issuer, self.jwks_uri, frozenset(self.audiences))


class ServiceSettings(BaseModel):
    """Bind one service process to one immutable agent or network instance."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1]
    kind: Literal["agent", "network"]
    instance_id: str
    owner_id: str | None = None
    network_id: str
    public_origin: str
    control_origin: str
    control_port: int
    listen_host: str = "127.0.0.1"
    listen_port: int
    tls_certificate: str
    tls_private_key: str
    profile: Literal["trusted_process", "restricted_linux"] = "trusted_process"
    database: DatabaseSettings
    trusts: list[TrustSettings]
    network_origin: str | None = None
    network_issuer: str | None = None
    network_agent_profile: str | None = None
    network_ca_file: str | None = None
    membership_publisher_profile: str | None = None
    peer_agent_profile: str | None = None
    work_contract_profile: str | None = None
    worker_catalog: str | None = None
    launcher_connection: str | None = None
    artifact_volume: str | None = None
    worker_staging_root: str | None = None
    recovery_journal_profile: str | None = None
    recovery_authority_journal_profile: str | None = Field(default=None, max_length=4096)
    recovery_accounting_journal_profile: str | None = Field(default=None, max_length=4096)
    recovery_action_journal_profile: str | None = Field(default=None, max_length=4096)
    input_retention_seconds: int = Field(default=86400, ge=1, le=2147483647)
    result_retention_seconds: int = Field(default=604800, ge=1, le=2147483647)
    knowledge_retention_seconds: int = Field(default=604800, ge=1, le=2147483647)
    history_retention_seconds: int = Field(default=2592000, ge=1, le=2147483647)
    configuration_retention_seconds: int | None = Field(default=None, ge=1, le=2147483647)

    peer_issuer: str | None = None
    peer_authorities: dict[str, str] = {}
    peer_ca_file: str | None = None

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject inconsistent identity, endpoint and ownership configuration."""
        if self.recovery_action_journal_profile is not None and (
            self.kind != "agent" or not Path(self.recovery_action_journal_profile).is_absolute()
        ):
            raise ValueError("agent_recovery_action_profile_required")
        if self.recovery_authority_journal_profile is not None and (
            self.kind != "agent" or not Path(self.recovery_authority_journal_profile).is_absolute()
        ):
            raise ValueError("agent_recovery_authority_profile_required")
        if (
            self.recovery_accounting_journal_profile is not None
            and not Path(self.recovery_accounting_journal_profile).is_absolute()
        ):
            raise ValueError("absolute_recovery_accounting_profile_required")
        if (self.network_origin is None) != (self.network_agent_profile is None):
            raise ValueError("complete_network_authority_configuration_required")
        if self.network_origin is not None and (
            self.kind != "agent"
            or canonical_uri(self.network_origin) != self.network_origin
            or urlsplit(self.network_origin).path != "/"
        ):
            raise ValueError("canonical_network_origin_required")
        if self.network_origin is not None and self.network_issuer not in {
            t.issuer for t in self.trusts
        }:
            raise ValueError("configured_network_issuer_required")
        if self.membership_publisher_profile is not None and self.kind != "network":
            raise ValueError("network_publisher_required")
        if self.worker_catalog is not None and self.work_contract_profile is None:
            raise ValueError("worker_contract_profile_required")
        if self.worker_staging_root is not None and (
            self.kind != "agent"
            or self.artifact_volume is None
            or self.worker_catalog is None
            or not self.worker_staging_root.startswith("/")
        ):
            # Received task inputs (ticket 58) need the agent's private artifact
            # volume, installed handlers and an absolute private staging root.
            raise ValueError("received_input_configuration_required")
        if self.profile == "restricted_linux" and (
            self.kind != "agent" or self.launcher_connection is None or self.worker_catalog is None
        ):
            raise ValueError("restricted_launcher_configuration_required")
        if self.launcher_connection is not None and self.profile != "restricted_linux":
            raise ValueError("restricted_launcher_profile_required")
        if self.work_contract_profile is not None and (
            self.kind != "agent" or self.peer_agent_profile is None
        ):
            raise ValueError("work_peer_identity_required")
        if self.peer_agent_profile is not None and (
            self.kind != "agent" or self.peer_issuer not in {t.issuer for t in self.trusts}
        ):
            raise ValueError("agent_peer_identity_required")
        if len(self.peer_authorities) > 64 or (
            self.peer_authorities and self.peer_agent_profile is None
        ):
            raise ValueError("bounded_peer_authorities_required")
        for agent, origin in self.peer_authorities.items():
            if (
                UUID(agent).version != 4
                or canonical_uri(origin) != origin
                or urlsplit(origin).path != "/"
            ):
                raise ValueError("canonical_peer_authority_required")
        UUID(self.instance_id)
        UUID(self.network_id)
        if self.owner_id is not None:
            UUID(self.owner_id)
        if (self.kind == "agent") != (self.owner_id is not None):
            raise ValueError("invalid_service_ownership")
        if self.kind == "network" and self.network_id != self.instance_id:
            raise ValueError("network_instance_binding_required")
        if (
            canonical_uri(self.public_origin) != self.public_origin
            or urlsplit(self.public_origin).path != "/"
        ):
            raise ValueError("canonical_service_origin_required")
        # Public container ingress is explicitly TLS-only; default remains loopback.
        if self.listen_host not in {"127.0.0.1", "0.0.0.0"} or not 1 <= self.listen_port <= 65535:  # noqa: S104
            raise ValueError("invalid_listener")
        if not 1 <= len(self.trusts) <= 4 or len({trust.issuer for trust in self.trusts}) != len(
            self.trusts
        ):
            raise ValueError("invalid_trust_profiles")
        if (
            canonical_uri(self.control_origin) != self.control_origin
            or urlsplit(self.control_origin).path != "/"
            or not 1 <= self.control_port <= 65535
            or self.control_port == self.listen_port
        ):
            raise ValueError("separate_control_listener_required")
        for trust in self.trusts:
            main = set(trust.audiences) - {trust.peer_audience}
            if (
                len(main) not in {0, 1}
                or len(trust.audiences) != len(set(trust.audiences))
                or (trust.peer_audience is not None and trust.peer_audience not in trust.audiences)
            ):
                raise ValueError("explicit_service_audiences_required")
            trust.profile()
        return self

    def tls_context(self) -> ssl.SSLContext:
        """Check private key permissions and the certificate/key pair before binding."""
        _read_file(Path(self.tls_private_key), 16384, private=True)
        _read_file(Path(self.tls_certificate), 65536, private=False)
        try:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            context.load_cert_chain(self.tls_certificate, self.tls_private_key)
            return context
        except OSError, ssl.SSLError:
            raise ServiceFault("invalid_service_tls") from None


def load_settings(path: Path) -> ServiceSettings:
    """Load bounded strict TOML with credential references, never executable configuration."""
    try:
        data = tomllib.loads(_read_file(path, 65536, private=False).decode("utf-8"))
        return ServiceSettings.model_validate(data)
    except ValueError, UnicodeError, ValidationError:
        raise ServiceFault("invalid_service_configuration") from None


@dataclass(frozen=True)
class PoolProfile:
    """Reserve independent database capacity for management and safety operations."""

    ordinary: int
    control: int
    overflow: int = field(default=0, init=False)

    @classmethod
    def for_service(cls, kind: Literal["agent", "network"]) -> PoolProfile:
        """Return the approved Q6 pool sizes, with no overflow capacity."""
        return cls(2, 1) if kind == "agent" else cls(4, 2)


def load_database_settings(path: Path) -> DatabaseSettings:
    """Read an operator/runtime database reference file without embedding credentials."""
    try:
        data = tomllib.loads(_read_file(path, 16384, private=False).decode("utf-8"))
        return DatabaseSettings.model_validate(data)
    except ValueError, UnicodeError, ValidationError:
        raise ServiceFault("invalid_database_configuration") from None
