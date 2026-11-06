"""Load operator-provisioned agent identity references without granting enrollment authority."""

from __future__ import annotations

import ssl
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import rfc8785
from joserfc.errors import JoseError
from joserfc.jwk import ECKey, RSAKey
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from mycelial.identity import ServiceTokenClient
from mycelial.identity._wire import canonical_uri
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_body


class AgentProfile(BaseModel):
    """Keep only registered identifiers/endpoints and protected key-file references."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1]
    network_id: UUID = Field(alias="networkId")
    agent_id: UUID = Field(alias="agentId")
    principal_id: UUID = Field(alias="principalId")
    client_id: str = Field(alias="clientId", min_length=1, max_length=256)
    token_endpoint: str = Field(alias="tokenEndpoint", min_length=1, max_length=2048)
    assertion_key_file: str = Field(alias="assertionKeyFile", min_length=1, max_length=4096)
    proof_key_file: str = Field(alias="proofKeyFile", min_length=1, max_length=4096)

    @field_validator("version", mode="before")
    @classmethod
    def version_integer(cls, value: Any) -> Any:
        """Reject boolean/coerced protocol versions before Literal validation."""
        if type(value) is not int:
            raise ValueError("invalid_profile_version")
        return value

    @model_validator(mode="after")
    def bindings(self) -> AgentProfile:
        """Require UUIDv4 identities and an exact canonical HTTPS token endpoint."""
        if any(value.version != 4 for value in (self.network_id, self.agent_id, self.principal_id)):
            raise ValueError("invalid_registered_identity")
        if canonical_uri(self.token_endpoint) != self.token_endpoint:
            raise ValueError("invalid_registered_token_endpoint")
        return self

    def token_client(self, tls: ssl.SSLContext) -> ServiceTokenClient:
        """Read owner-private regular key files and return an ephemeral token client."""
        return load_token_client(
            self.client_id, self.token_endpoint, self.assertion_key_file, self.proof_key_file, tls
        )


def load_token_client(
    client_id: str,
    token_endpoint: str,
    assertion_key_file: str,
    proof_key_file: str,
    tls: ssl.SSLContext,
) -> ServiceTokenClient:
    """Load bounded private RSA/DPoP key files for an explicitly provisioned service."""
    try:
        assertion = RSAKey.import_key(
            decode_body(_read_file(Path(assertion_key_file), 16384, private=True))
        )
        proof = ECKey.import_key(decode_body(_read_file(Path(proof_key_file), 16384, private=True)))
        if (
            not assertion.is_private
            or not 2048 <= assertion.public_key.key_size <= 4096
            or not isinstance(assertion.get("kid"), str)
            or not assertion.get("kid")
            or not proof.is_private
            or proof.as_dict().get("crv") != "P-256"
        ):
            raise ValueError
        return ServiceTokenClient(client_id, token_endpoint, assertion, proof, tls=tls)
    except OSError, ValueError, TypeError, KeyError, JoseError, ServiceFault:
        raise ServiceFault("invalid_agent_configuration", 400) from None


def load_agent_profile(path: Path) -> AgentProfile:
    """Reject unknown/ambiguous fields and mutable untrusted configuration files."""
    try:
        content = _read_file(path, 16384, private=False, integrity=True)
        data = decode_body(content)
        return AgentProfile.model_validate_json(rfc8785.dumps(data))
    except OSError, ValueError, TypeError, ValidationError, ServiceFault:
        raise ServiceFault("invalid_agent_configuration", 400) from None
