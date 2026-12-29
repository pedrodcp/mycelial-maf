"""Each published operation refuses a caller without its audience, sign-in or scope."""

from __future__ import annotations

import base64
import json
import os
import platform
import time
from typing import Any
from uuid import uuid4

import httpx2
import pytest

from mycelial.identity import create_dpop_proof
from mycelial.identity.client import BoundAccessToken, ServiceTokenClient
from tests.integration.test_work_postgres import (
    WorkEnvironment,
)
from tests.integration.test_work_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_work_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_work_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_work_postgres import (
    work_environment as work_environment,
)
from tools.identity_fixture import ROOT

pytestmark = pytest.mark.skipif(
    os.environ.get("MYCELIAL_WORK_INTEGRATION") != "1" or platform.system() != "Linux",
    reason="requires explicit real authority and data authorization",
)

# In the published contract, but no service answers them yet (ticket 34). Remove a name
# here when its operation is built: the checks below then apply to it.
UNSERVED = {
    "declareArtifactOwner",
    "uploadArtifactOwner",
    "readArtifactOwner",
    "downloadArtifactOwner",
    "readArtifactPeer",
    "downloadArtifactPeer",
}


def scopes(token: BoundAccessToken) -> set[str]:
    """Read which scopes the real identity service put in a token."""
    payload = token.value.split(".")[1]
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    return set(str(claims["scope"]).split())


def test_each_operation_refuses_a_missing_sign_in_a_wrong_audience_and_a_wrong_scope(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    routes: list[dict[str, Any]] = json.loads(
        (ROOT / "docs/contracts/v1/api-routes.json").read_text()
    )
    network = e.network.session
    owner = e.policies.session
    assert isinstance(network, ServiceTokenClient) and isinstance(owner, ServiceTokenClient)
    sessions: dict[str, tuple[ServiceTokenClient, str]] = {
        "peer": (e.requester, "peer:task:report"),
        "owner": (owner, "owner:records:read"),
        "network": (network, "network:directory:read"),
    }
    tokens = {name: session.fetch_token(scope) for name, (session, scope) in sessions.items()}
    values = {
        "networkId": base.network_settings.instance_id,
        "agentId": e.settings.instance_id,
        "name": "echo",
        "version": "1",
        "sha256": "a" * 64,
    }
    wrong: dict[str, dict[str, int]] = {}
    checked: dict[str, set[str]] = {"right scope": set(), "wrong scope": set()}
    with httpx2.Client(verify=base.fixture.tls, trust_env=False, timeout=10) as http:

        def call(route: dict[str, Any], caller: str | None) -> int:
            settings = base.network_settings if route["audience"] == "network" else e.settings
            path = "/".join(
                values.get(part[1:-1], str(uuid4())) if part[:1] == "{" else part
                for part in route["path"].split("/")
            )
            control = (
                path.startswith("/v1/owner/") and route["operationId"] != "ingestOwnerEvent"
            ) or route["scope"] in {"network:membership:admin", "network:configuration:claim"}
            uri = (settings.control_origin if control else settings.public_origin) + path[1:]
            for _ in range(20):
                headers = {}
                if caller is not None:
                    token = tokens[caller].value
                    proof = create_dpop_proof(
                        sessions[caller][0].proof_key, route["method"], uri, access_token=token
                    )
                    headers = {"Authorization": "DPoP " + token, "DPoP": proof}
                body = b"{}" if route["requestSchema"] else None
                status = http.request(
                    route["method"], uri, content=body, headers=headers
                ).status_code
                # Refused callers share one small allowance for each source address.
                if status != 429:
                    return status
                time.sleep(0.5)
            raise AssertionError("the source allowance did not return")

        for route in routes:
            name, audience = route["operationId"], route["audience"]
            other = "owner" if audience == "peer" else "peer"
            if name in UNSERVED:
                continue
            answers = {"no sign-in": call(route, None), "wrong audience": call(route, other)}
            allowed = route["scope"] in scopes(tokens[audience])
            own = call(route, audience)
            # One answer for each unusable credential tells a caller nothing about the reason.
            # The right scope gets past the sign-in, so the refusals above have the right cause.
            if set(answers.values()) != {401} or (own == 401) is allowed:
                wrong[name] = {**answers, "own audience": own}
            checked["right scope" if allowed else "wrong scope"].add(name)
    assert wrong == {}
    assert len(checked["wrong scope"]) >= 20 and len(checked["right scope"]) >= 20, checked
