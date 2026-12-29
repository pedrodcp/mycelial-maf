"""Use the owner's installed commands against a real service, issuer and database."""

from __future__ import annotations

import os
import time
import tomllib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import rfc8785

from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.knowledge import FactType, KnowledgeStore
from mycelial.services.origins import OriginStore
from mycelial.services.performance import PerformanceStore
from mycelial.services.retention import RetentionStore
from tests.integration.owner_commands import owner_commands
from tests.integration.test_policy_postgres import Environment, activate, environment, policy
from tools.identity_fixture import real_services_host

__all__ = ["environment"]
pytestmark = [
    pytest.mark.acceptance("A15", "A18", "A71"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_POLICY_INTEGRATION") != "1" or not real_services_host(),
        reason="requires explicit real PostgreSQL/Keycloak policy compatibility qualification",
    ),
]

# This owner also registers the private content that knowledge and retention refer to.
SCOPES = ("owner:records:read", "owner:policy:manage", "owner:artifact:manage")


def reference_options(reference: dict[str, str]) -> list[str]:
    return [part for name, value in reference.items() for part in (f"--{name}", value)]


def test_signed_in_owner_uses_each_record_command(environment: Environment, tmp_path: Path) -> None:
    e = environment
    activate(e, policy(e))
    example = Path("docs/contracts/v1/policy-example.toml").read_text()
    identity = tomllib.loads(example)
    written = example.replace(identity["ownerId"], str(e.settings.owner_id)).replace(
        identity["agentId"], e.settings.instance_id
    )
    reference = definition_reference(parse_policy_toml(written.encode()))
    registered = e.client.register_toml(written.encode(), command_id=uuid4())
    assert registered["statusPath"].endswith(reference["sha256"])
    with owner_commands(e.fixture, e.operator, e.settings, tmp_path, *SCOPES) as owner:
        refreshed = owner.process("auth refresh", *owner.sign_in_options)
        assert (refreshed.returncode, refreshed.stdout) == (0, "Session refreshed and validated.\n")

        report = owner.run("diagnostics")
        assert report["agentId"] == e.settings.instance_id and report["state"] == "ready"

        body = policy(e)
        source = tmp_path / "policy.json"
        source.write_bytes(rfc8785.dumps(body))
        named = reference_options(definition_reference(body))
        selected = ["--kind", "policy", *named]
        owner.run(
            "definition register", "--kind", "policy", "--body", source, "--command-id", uuid4()
        )
        assert owner.run("definition read", *named)["body"] == body
        current = next(
            item
            for item in owner.run("definition list")["items"]
            if item["kind"] == "policy" and item["state"] == "active"
        )
        active = owner.run(
            "definition activate",
            *selected,
            "--expected-revision",
            current["revision"],
            "--command-id",
            uuid4(),
        )
        assert active["definitionRef"] == definition_reference(body)
        stale = owner.process(
            "definition activate",
            *owner.options,
            *selected,
            "--expected-revision",
            current["revision"],
            "--command-id",
            uuid4(),
        )
        assert (stale.returncode, stale.stdout) == (5, "")

        origins, short, fact = OriginStore(e.store.store), uuid4(), uuid4()
        for name, content, seconds in ((short, b"short", 1), (fact, rfc8785.dumps(True), 600)):
            origins.register_original(
                e.identity,
                name,
                content,
                classification="internal",
                delete_by=datetime.now(UTC) + timedelta(seconds=seconds),
                allow_minimal_control=True,
            )
        known = KnowledgeStore(e.store.store).record(
            e.identity,
            uuid4(),
            fact,
            FactType("availability", "1", b'{"type":"boolean"}', ("check",), 300, ()),
            subject="opaque-subject",
            context="opaque-context",
            source="check",
            checked=True,
            source_kind="local_check",
            observed_at=datetime.now(UTC),
        )
        shown = owner.run("knowledge show", "--observation-id", known["observationId"])
        assert shown["sourceRef"] == "check" and "value" not in shown
        assert owner.run("knowledge list")["items"] == [shown]

        with e.pools.ordinary.begin() as connection:
            PerformanceStore(e.store.store).used(connection, "echo", uuid4(), expected=None)
        assert "items" in owner.run("performance list", "--limit", "1")

        assert "items" in owner.run("retention preview")
        time.sleep(1.1)
        RetentionStore(e.store.store).poll()
        assert owner.run("retention status")["cleaned"] >= 1
        removed = next(
            item
            for item in owner.run("retention list")["items"]
            if UUID(item["artifactRef"]["artifactId"]) == short
        )
        same = owner.run("retention show", "--report-id", removed["reportId"])
        assert same["artifactRef"] == removed["artifactRef"]

        revoked = owner.run(
            "definition revoke",
            *selected,
            "--expected-revision",
            active["revision"],
            "--command-id",
            uuid4(),
        )
        assert revoked["state"] == "revoked"
    # After the sign-out the same command has no session to use.
    refused = owner.process("diagnostics", *owner.options)
    assert (refused.returncode, refused.stdout) == (3, "")
