"""Qualify the protected inline disclosure broker at its installed compatibility seam."""

from __future__ import annotations

import os
import platform
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, text

from mycelial.services.origins import RegisteredContent
from mycelial.services.settings import ServiceFault
from tests.integration.test_disclosure_postgres import (
    DisclosureEnvironment,
    activate_sharing,
    registered,
)
from tests.integration.test_disclosure_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_goals_postgres import allocation_case as _allocation_case
from tests.integration.test_live_authority import environment as _authority_environment
from tools.restore_successor_fixture import close_gate

if TYPE_CHECKING:
    from mycelial.services.disclosure_broker import (
        DisclosureBroker,
        DisclosureOffer,
        DisclosureRecipient,
        DisclosureSendRecord,
        DisclosureStream,
    )

disclosure_environment = _disclosure_environment
allocation_case = _allocation_case
authority_environment = _authority_environment

pytestmark = [
    pytest.mark.acceptance("A09", "A19", "A41", "A73"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DISCLOSURE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit protected disclosure compatibility qualification",
    ),
]


def broker(
    e: DisclosureEnvironment,
    content: RegisteredContent,
    deliver: Callable[[DisclosureOffer, DisclosureStream], None],
) -> tuple[DisclosureBroker, object, DisclosureRecipient]:
    from mycelial.services.disclosure_broker import (
        DisclosureBroker,
        DisclosureRecipient,
        DisclosureScope,
        DisclosureTarget,
    )

    base, goals, _, identity, _, goal = e.case
    session = object()
    now = datetime.now(UTC)
    scope = DisclosureScope(
        uuid4(),
        identity,
        {"kind": "goal", "goalRef": goal["goalRef"]},
        UUID(base.fixture.second_agent_id),
        now,
        now + timedelta(minutes=2),
        frozenset({content.artifact_id}),
        frozenset({"work"}),
    )

    def authority(connection: Connection, supplied: object) -> DisclosureScope:
        if supplied is not session:
            raise ServiceFault("execution_boundary_unavailable", 403)
        current = goals.load(connection, UUID(goal["goalRef"]["goalId"]))["record"]
        if current["lifecycle"] not in {"active", "blocked"}:
            raise ServiceFault("context_unavailable", 403)
        goals.policy.require_definition(
            connection, "goal_type", current["goalTypeRef"], pinned=True
        )
        return scope

    target = DisclosureTarget(UUID(base.fixture.second_agent_id), deliver)
    sender = DisclosureBroker(
        base.authority.store,
        {UUID(base.agent_settings.instance_id): e.sender},
        target=target,
        authority=base.gate,
        context_authority=authority,
        compatibility_only=True,
    )
    recipient = DisclosureRecipient(
        UUID(base.fixture.second_agent_id), {UUID(base.agent_settings.instance_id): e.recipient}
    )
    return sender, session, recipient


def test_online_claims_do_not_create_another_dispatch_after_lost_reply(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    activate_sharing(e)
    content = registered(e)
    observed: list[bytes] = []

    def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
        observed.append(stream.read())

    sender, session, recipient = broker(e, content, deliver)
    action, transfer = uuid4(), uuid4()
    offer = sender.prepare(session, action, transfer, content.artifact_id, purpose="work")
    recipient.claim(offer)
    delivered = sender.dispatch(session, action)
    assert delivered.state == "settled" and delivered.outcome == "delivered"
    assert observed == [content.data]
    recipient.claim(offer)
    assert sender.prepare(session, action, transfer, content.artifact_id, purpose="work") == offer
    assert sender.dispatch(session, action) == delivered
    assert observed == [content.data]


def test_a_closed_class_stops_the_disclosure_of_a_restored_agent(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    activate_sharing(e)
    content = registered(e)
    observed: list[bytes] = []

    def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
        observed.append(stream.read(1))
        with e.case[0].operator.begin() as connection:
            close_gate(connection)
        stream.read()
        pytest.fail("a closed class released another chunk")

    sender, session, recipient = broker(e, content, deliver)
    action = uuid4()
    offer = sender.prepare(session, action, uuid4(), content.artifact_id, purpose="work")
    recipient.claim(offer)
    try:
        result = sender.dispatch(session, action)
        assert result.state == "uncertain" and result.outcome == "unknown"
        assert observed == [content.data[:1]]
    finally:
        with e.case[0].operator.begin() as connection:
            connection.execute(text("DELETE FROM control.restore_state"))
    # An open class later never gives the spent claim back.
    assert sender.dispatch(session, action) == result
    assert observed == [content.data[:1]]


def test_partial_disclosure_stops_after_revocation_and_cannot_restart(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    activate_sharing(e)
    content = registered(e)
    observed: list[bytes] = []

    def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
        observed.append(stream.read(1))
        e.origins.set_consent(e.case[2], content.artifact_id, expected_revision=1, allowed=False)
        stream.read()
        pytest.fail("revoked origin released another chunk")

    sender, session, recipient = broker(e, content, deliver)
    action = uuid4()
    offer = sender.prepare(session, action, uuid4(), content.artifact_id, purpose="work")
    recipient.claim(offer)
    result = sender.dispatch(session, action)
    assert result.state == "uncertain" and result.outcome == "unknown"
    assert observed == [content.data[:1]]
    assert sender.dispatch(session, action) == result
    assert observed == [content.data[:1]]
    e.origins.set_consent(e.case[2], content.artifact_id, expected_revision=2, allowed=True)
    # Restoring owner consent never revives the consumed action or its decisions.
    assert sender.dispatch(session, action) == result
    with pytest.raises(ServiceFault, match="forbidden"):
        recipient.claim(offer)


def test_concurrent_dispatch_and_service_restart_retain_one_claim(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from mycelial.services.disclosure_broker import DisclosureBroker
    from tools.service_fixture import wait_for_service_ready

    e = disclosure_environment
    activate_sharing(e)
    content = registered(e)
    observed: list[bytes] = []

    def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
        observed.append(stream.read())

    sender, session, recipient = broker(e, content, deliver)
    action = uuid4()
    offer = sender.prepare(session, action, uuid4(), content.artifact_id, purpose="work")
    recipient.claim(offer)
    barrier = Barrier(2)

    def dispatch() -> DisclosureSendRecord:
        barrier.wait(timeout=10)
        return sender.dispatch(session, action)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: dispatch(), range(2)))
    assert len(observed) == 1 and observed == [content.data]
    assert all(result.dispatch_claim_id is not None for result in results)
    base = e.case[0]
    base.fixture.docker("restart", "--time", "1", base.service_container)
    wait_for_service_ready(base.fixture, base.agent_settings, base.service_container)
    recipient.claim(offer)
    restarted = DisclosureBroker(
        sender.store,
        sender.authorities.clients,
        target=sender.target,
        authority=sender.authority,
        context_authority=sender.context_authority,
        compatibility_only=True,
    )
    assert restarted.dispatch(session, action).outcome == "delivered"
    assert observed == [content.data]


def test_every_source_and_sender_need_separate_exact_approval(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    from mycelial.services.disclosure_broker import DisclosureRecipient
    from mycelial.services.wire import PageRequest

    e = disclosure_environment
    activate_sharing(e, "require_approval")
    first, second = registered(e, consent=False), registered(e)
    content = e.origins.register_derived(
        e.case[2],
        uuid4(),
        b'{"total":8}',
        sources=(first.artifact_id, second.artifact_id),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    observed: list[bytes] = []

    def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
        observed.append(stream.read())

    sender, session, recipient = broker(e, content, deliver)
    action = uuid4()
    with pytest.raises(ServiceFault, match="forbidden"):
        sender.prepare(session, action, uuid4(), content.artifact_id, purpose="work")
    e.origins.set_consent(e.case[2], first.artifact_id, expected_revision=1, allowed=True)
    offer = sender.prepare(session, action, uuid4(), content.artifact_id, purpose="work")
    assert len(offer.decisions) == 3
    unknown = DisclosureRecipient(UUID(e.case[0].fixture.second_agent_id), {})
    with pytest.raises(ServiceFault, match="disclosure_authority_unavailable"):
        unknown.claim(offer)
    approvals = [
        approval
        for approval in e.approvals.approvals(PageRequest(100))["items"]
        if approval["binding"]["actionId"] == str(action)
    ]
    assert len(approvals) == 4
    own = next(a for a in approvals if a["binding"]["recipientRef"].startswith("disclosure-send:"))
    sources = [a for a in approvals if a != own]
    for approval in sources[:-1]:
        e.approvals.change(
            UUID(approval["approvalId"]), approval["revision"], command="grant", command_id=uuid4()
        )
    with pytest.raises(ServiceFault, match="forbidden"):
        recipient.claim(offer)
    last = sources[-1]
    e.approvals.change(
        UUID(last["approvalId"]), last["revision"], command="grant", command_id=uuid4()
    )
    recipient.claim(offer)
    with pytest.raises(ServiceFault, match="approval_pending"):
        sender.dispatch(session, action)
    assert observed == []
    e.approvals.change(
        UUID(own["approvalId"]), own["revision"], command="grant", command_id=uuid4()
    )
    assert sender.dispatch(session, action).outcome == "delivered"
    assert observed == [content.data]
    assert all(e.approvals.read(UUID(a["approvalId"]))["state"] == "consumed" for a in approvals)
    with pytest.raises(ServiceFault, match="conflict"):
        sender.prepare(session, action, uuid4(), content.artifact_id, purpose="work")


def test_slow_later_authority_cannot_hide_an_earlier_origin_revocation(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    import asyncio

    import httpx2

    from mycelial.services.disclosure_broker import DisclosureBroker
    from mycelial.services.disclosure_client import DisclosureClient

    e = disclosure_environment
    activate_sharing(e)
    first, second = registered(e), registered(e)
    content = e.origins.register_derived(
        e.case[2],
        uuid4(),
        b'{"total":8}',
        sources=(first.artifact_id, second.artifact_id),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    observed: list[bytes] = []

    def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
        observed.append(stream.read())

    sender, session, recipient = broker(e, content, deliver)
    action = uuid4()
    offer = sender.prepare(session, action, uuid4(), content.artifact_id, purpose="work")
    recipient.claim(offer)

    class SlowAuthority(httpx2.AsyncBaseTransport):
        reads = 0

        async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
            self.reads += 1
            # Dispatch and target entry each check all three originals with one
            # request. Revoke the first while a check at target entry is delayed;
            # the last two originals remain valid.
            if self.reads == 5:
                e.origins.set_consent(
                    e.case[2], first.artifact_id, expected_revision=1, allowed=False
                )
                await asyncio.sleep(6)
            async with httpx2.AsyncClient(verify=e.case[0].fixture.tls, trust_env=False) as http:
                response = await http.request(
                    request.method,
                    str(request.url),
                    headers=request.headers,
                    content=request.content,
                )
                return httpx2.Response(
                    response.status_code, headers=response.headers, content=response.content
                )

    slow = DisclosureClient(
        e.case[0].agent_settings.public_origin,
        UUID(e.case[0].agent_settings.instance_id),
        e.sessions[0],
        tls=e.case[0].fixture.tls,
        transport=SlowAuthority(),
    )
    guarded = DisclosureBroker(
        sender.store,
        {slow.agent: slow},
        target=sender.target,
        authority=sender.authority,
        context_authority=sender.context_authority,
        compatibility_only=True,
    )
    try:
        result = guarded.dispatch(session, action)
        assert observed == []
        assert result.outcome == "not_sent"
    finally:
        slow.close()
