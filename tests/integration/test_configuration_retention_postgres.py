"""Qualify explicit owner-definition retention through real policy-store operations."""

from __future__ import annotations

import os
import platform
import time
from uuid import uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.operator import configure_retention
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tests.integration.test_policy_postgres import Environment, environment, policy

__all__ = ["environment"]
pytestmark = [
    pytest.mark.acceptance("A19", "A71", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_CONFIGURATION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL owner-definition retention qualification",
    ),
]


def test_registered_policy_expires_at_original_operator_configuration_bound(
    environment: Environment,
) -> None:
    e = environment
    # model_copy lets this behavior test run against the previous package: its
    # operator/store currently ignore this explicit period, so the read stays live.
    settings = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    store = PolicyStore(ControlStore(e.pools, settings))
    body = policy(e)
    reference = definition_reference(body)
    with e.operator.begin() as connection:
        configure_retention(connection, settings)
    try:
        store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
        )
        assert store.read(e.identity, reference)["body"] == body
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.read(e.identity, reference)
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_expired_registration_retry_cannot_refresh_or_rehydrate_a_missing_body(
    environment: Environment,
) -> None:
    e = environment
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    store = PolicyStore(ControlStore(e.pools, short))
    body = policy(e)
    reference = definition_reference(body)
    with e.operator.begin() as connection:
        configure_retention(connection, short)
    try:
        store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
        )
        with e.operator.begin() as connection:
            original = connection.execute(
                text(
                    "SELECT r.* FROM control.configuration_retention r JOIN "
                    "control.definitions d USING(body_id) WHERE d.name=:name AND "
                    "d.version=:version AND d.sha256=:sha256"
                ),
                reference,
            ).one()
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
            )
        # Simulate a restore that retained the safe identity/clock but excluded
        # private configuration. A registration retry is not restore authority.
        with e.operator.begin() as connection:
            connection.execute(
                text("DELETE FROM payload.definition_bodies WHERE body_id=:body"),
                {"body": original.body_id},
            )
            configure_retention(connection, e.settings)
        restored = PolicyStore(ControlStore(e.pools, e.settings))
        with pytest.raises(ServiceFault, match="configuration_expired"):
            restored.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
            )
        with pytest.raises(ServiceFault, match="configuration_expired"):
            restored.read(e.identity, reference)
        with e.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT * FROM control.configuration_retention WHERE body_id=:body"),
                    {"body": original.body_id},
                ).one()
                == original
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.definition_bodies WHERE body_id=:body"),
                    {"body": original.body_id},
                ).scalar_one()
                == 0
            )
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_reconfigured_period_after_unconfigured_interval_cannot_revive_a_policy(
    environment: Environment,
) -> None:
    e = environment
    store = PolicyStore(ControlStore(e.pools, e.settings))
    body = policy(e)
    reference = definition_reference(body)
    absent = e.settings.model_copy(update={"configuration_retention_seconds": None})
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    with e.operator.begin() as connection:
        configure_retention(connection, e.settings)
    store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    assert store.read(e.identity, reference)["body"] == body
    try:
        with e.operator.begin() as connection:
            configure_retention(connection, absent)
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            store.read(e.identity, reference)
        with e.operator.begin() as connection:
            configure_retention(connection, short)
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.read(e.identity, reference)
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.read(e.identity, reference)
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_local_shortening_requires_operator_sync_and_cannot_later_revive_content(
    environment: Environment,
) -> None:
    e = environment
    configured = PolicyStore(ControlStore(e.pools, e.settings))
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    unsynchronized = PolicyStore(ControlStore(e.pools, short))
    body = policy(e)
    reference = definition_reference(body)
    with e.operator.begin() as connection:
        configure_retention(connection, e.settings)
    configured.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    try:
        with pytest.raises(ServiceFault, match="configuration_policy_sync_required") as read:
            unsynchronized.read(e.identity, reference)
        assert read.value.status == 503
        with pytest.raises(
            ServiceFault, match="configuration_policy_sync_required"
        ) as registration:
            unsynchronized.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": policy(e)}),
            )
        assert registration.value.status == 503
        with e.operator.begin() as connection:
            configure_retention(connection, short)
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            unsynchronized.read(e.identity, reference)
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            configured.read(e.identity, reference)
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
