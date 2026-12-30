"""Attack the sign-in of a real service, then search its logs and storage for secrets."""

from __future__ import annotations

import json
import os
import platform
import subprocess
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
from joserfc.jwk import KeySet, RSAKey
from sqlalchemy import Engine, text

from mycelial.identity.client import ServiceTokenClient
from mycelial.services.settings import read_secret
from tests.integration.test_hostile_requests_postgres import rows
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    input_with_disclosure,
    request_with_disclosure,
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
from tools.hostile_tokens import Headers, attacks, decode, valid
from tools.service_fixture import wait_for_service_ready

pytestmark = [
    pytest.mark.acceptance("A02", "A17", "A58", "A59", "A81"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_WORK_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real authority and data authorization",
    ),
]

SCOPE = "peer:task:read"


def send(http: httpx2.Client, method: str, uri: str, build: Callable[[], Headers]) -> Any:
    """Repeat only when the small allowance for refused callers is empty."""
    for _ in range(60):
        response = http.request(method, uri, headers=build())
        if response.status_code != 429:
            return response
        time.sleep(0.5)
    raise AssertionError("the source allowance did not return")


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_no_changed_sign_in_reaches_a_real_service(work_environment: WorkEnvironment) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    token = e.requester.fetch_token(SCOPE).value
    key = e.requester.proof_key
    base = f"{e.settings.public_origin}v1/agents/{e.settings.instance_id}"
    # An unknown task answers 404 only after the sign-in is accepted.
    uri = f"{base}/tasks/{uuid4()}"
    before = rows(e.operator)
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=20) as http:
        published = KeySet.import_key_set(
            http.get(f"{fixture.issuer}/protocol/openid-connect/certs").json()
        )
        issuer_key = published.get_by_kid(decode(token.split(".")[0])["kid"])
        assert isinstance(issuer_key, RSAKey)
        assert send(http, "GET", uri, lambda: valid(token, key, "GET", uri)).status_code == 404

        answers: dict[str, tuple[int, str]] = {}
        for name, build in attacks(
            token,
            key,
            issuer_key,
            "GET",
            uri,
            other_uri=uri.replace(e.settings.public_origin, e.root_settings.public_origin),
            now=int(time.time()),
        ).items():
            response = send(http, "GET", uri, build)
            answers[name] = (response.status_code, response.json()["code"])
        # A stolen token of another agent needs that agent's own key.
        stolen = e.provider.fetch_token(SCOPE).value
        answers["stolen token"] = (
            send(http, "GET", uri, lambda: valid(stolen, key, "GET", uri)).status_code,
            "unauthenticated",
        )
        assert set(answers.values()) == {(401, "unauthenticated")}, {
            name: value for name, value in answers.items() if value[0] != 401
        }

        # Two different values for one header, and a token outside its header.
        doubled = send(
            http, "GET", uri, lambda: [*valid(token, key, "GET", uri), ("Authorization", "DPoP x")]
        )
        assert doubled.status_code == 400
        outside = send(http, "GET", uri + f"?access_token={token}", lambda: [])
        assert outside.status_code in {400, 401}
        assert token not in doubled.text + outside.text

        # One proof sent four times at the same moment is used once.
        def one(headers: Headers) -> int:
            return http.get(uri, headers=headers).status_code

        for _ in range(4):
            time.sleep(10)  # Let the allowance for refused callers come back.
            headers = valid(token, key, "GET", uri)
            with ThreadPoolExecutor(max_workers=4) as pool:
                raced = list(pool.map(one, [headers] * 4))
            assert raced.count(404) <= 1 and set(raced) <= {404, 401, 429}, raced
            if raced.count(404) == 1 and 401 in raced:
                break
        assert raced.count(404) == 1 and 401 in raced, raced
        fixture.docker("restart", "--time", "1", e.container)
        wait_for_service_ready(fixture, e.settings, e.container)
        assert send(http, "GET", uri, lambda: headers).status_code == 401
        assert send(http, "GET", uri, lambda: valid(token, key, "GET", uri)).status_code == 404
    after = rows(e.operator)
    assert after["payload.work_tasks"] == before["payload.work_tasks"]
    assert after["control.principals"] == before["control.principals"]


def stored(engine: Engine) -> dict[str, str]:
    """Read each table of one service as text."""
    names, result = list(rows(engine)), {}
    with engine.connect() as connection:
        for name in names:
            values = connection.execute(text(f"SELECT to_jsonb(t)::text FROM {name} t"))  # noqa: S608
            result[name] = "\n".join(values.scalars())
    return result


def inside(value: str, content: str) -> bool:
    """Look for the plain value and for the form that a binary column shows."""
    return value in content or value.encode().hex() in content


@pytest.mark.skipif(
    os.environ.get("MYCELIAL_FIXTURE_PROCESSES") == "1",
    reason="the output of a service is kept only for containers",
)
@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_no_secret_or_content_reaches_a_log_and_no_secret_is_stored(
    work_environment: WorkEnvironment,
) -> None:
    """Use a full request, its private input and refused calls, then search everything."""
    e = work_environment
    base = e.disclosure.case[0]
    fixture = base.fixture
    private = "private-content-" + uuid4().hex
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    task = e.client.task(UUID(decision["taskRef"]["taskId"]))
    supplied, permit = input_with_disclosure(e, task, value={"message": private})
    e.client.deliver(supplied, disclosure_receipt=permit)

    tokens = {
        "peer token": e.requester.fetch_token(SCOPE).value,
        "provider token": e.provider.fetch_token(SCOPE).value,
    }
    uri = f"{e.settings.public_origin}v1/agents/{e.settings.instance_id}/tasks/{uuid4()}"
    proofs = {}
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=20) as http:
        for name, value in tokens.items():
            headers = valid(value, e.requester.proof_key, "GET", uri)
            proofs[name + " proof"] = headers[1][1]
            http.get(uri, headers=headers)
        damaged = http.post(
            f"{e.settings.public_origin}v1/agents/{e.settings.instance_id}/messages",
            content=json.dumps({"message": private})[:-1].encode(),
            headers=valid(tokens["peer token"], e.requester.proof_key, "POST", uri),
        )
        assert private not in damaged.text

    sessions = {"requester": e.requester, "provider": e.provider}
    owner = e.policies.session
    assert isinstance(owner, ServiceTokenClient)
    sessions["owner"] = owner
    secrets = {**tokens, **proofs}
    for name, session in sessions.items():
        for kind, key in (("sign-in", session.assertion_key), ("proof", session.proof_key)):
            secrets[f"{name} {kind} key"] = str(key.as_dict(private=True)["d"])
    for name, settings in (("provider", e.settings), ("root", e.root_settings)):
        secrets[f"{name} database password"] = read_secret(Path(settings.database.password_file))
    # A signed token is recognisable by its signature alone, also when its parts are split.
    secrets.update({name + " signature": value.split(".")[2] for name, value in tokens.items()})
    assert all(len(value) >= 16 for value in secrets.values())

    databases = {"provider": stored(e.operator), "root": stored(base.operator)}
    # The search works: it finds the content, and only in the tables for private content.
    holding = {
        f"{owner} {table}"
        for owner, tables in databases.items()
        for table, content in tables.items()
        if inside(private, content)
    }
    assert holding == {
        "provider payload.deliveries",
        "provider payload.work_tasks",
        "root payload.origin_contents",
    }
    found = {
        (name, f"{owner} {table}")
        for name, value in secrets.items()
        for owner, tables in databases.items()
        for table, content in tables.items()
        if inside(value, content)
    }
    assert found == set()

    for container in (e.container, base.service_container, base.network_container):
        output = subprocess.run(  # noqa: S603 - the fixture's engine and its own container
            [fixture.engine, "logs", container],
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        log = output.stdout + output.stderr
        assert private not in log
        assert [name for name, value in secrets.items() if value in log] == []
