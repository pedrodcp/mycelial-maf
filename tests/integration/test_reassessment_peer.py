"""Qualify peer publication with real TLS, DPoP and online network membership."""

from __future__ import annotations

import os
import platform
from uuid import UUID, uuid4

import pytest

from mycelial.identity.models import IdentityDenied
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.goal_client import GoalClient
from mycelial.services.network_client import NetworkClient
from mycelial.services.operator import register_event_source
from mycelial.services.settings import ServiceFault
from tests.integration.test_reassessment_postgres import event
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment
work_environment = _work_environment
pytestmark = [
    pytest.mark.acceptance("A21", "A26", "A27", "A46"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_REASSESSMENT_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real peer event component qualification",
    ),
]


def test_peer_event_uses_exact_registered_scope_and_cannot_manage_goals(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    source = uuid4().hex
    register_event_source(
        e.operator, UUID(fixture.agent_principal_id), source, "changed", "1", {"type": "integer"}
    )
    client = DeliveryClient(
        e.settings.public_origin, UUID(e.settings.instance_id), e.requester, tls=fixture.tls
    )
    owner = GoalClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.requester, tls=fixture.tls
    )
    try:
        first = client.publish_peer_event(event(source, "stable"))
        assert first["processingState"] == "pending"
        assert client.publish_peer_event(event(source, "stable")) == first
        with pytest.raises(ServiceFault, match="conflict"):
            client.publish_peer_event(event(source, "stable", 2))
        with pytest.raises(ServiceFault, match="forbidden"):
            client.publish_peer_event(event("forged", "new"))
        with pytest.raises(ServiceFault, match="invalid"):
            client.publish_peer_event(event(source, "new", "wrong-type"))
        with pytest.raises((ServiceFault, IdentityDenied)):
            owner.read(uuid4())
        # A live removal blocks fresh event delivery despite valid transport credentials.
        base = e.disclosure.case[0]
        with fixture.admin_login() as login:
            admin = NetworkClient(
                base.network_settings.control_origin,
                UUID(base.network_settings.network_id),
                login,
                tls=fixture.tls,
            )
            try:
                admin.suspend(UUID(fixture.agent_id), 2, "security", command_id=uuid4())
            finally:
                admin.close()
        with pytest.raises(ServiceFault):
            client.publish_peer_event(event(source, "after-suspension"))
    finally:
        client.close()
        owner.close()
