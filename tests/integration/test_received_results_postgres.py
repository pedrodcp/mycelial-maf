"""Check result custody and local retention against real PostgreSQL journals."""

from __future__ import annotations

import hashlib
import os
import platform
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_broker import DisclosureOffer, InlineDisclosureStream
from mycelial.services.origins import OriginStore
from mycelial.services.received_results import ReceivedResults, result_artifact_id
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tests.integration.test_received_artifacts_postgres import Environment, stamp
from tests.integration.test_received_artifacts_postgres import environment as environment
from tests.integration.test_received_artifacts_postgres import (
    fresh_disk_telemetry as fresh_disk_telemetry,
)

pytestmark = [
    pytest.mark.acceptance("A09", "A14", "A19", "A83"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECEIVED_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit PostgreSQL result-custody component verification",
    ),
]

RESULT = b'{"answer":42}'


@dataclass
class Claims:
    calls: int = 0
    withdraw: bool = False

    def claim(self, offer: DisclosureOffer) -> datetime:
        self.calls += 1
        if self.withdraw and self.calls > 1:
            raise ServiceFault("disclosure_unavailable", 403)
        return datetime.now(UTC) + timedelta(minutes=5)

    def verify(self, offer: DisclosureOffer) -> datetime:
        return self.claim(offer)


def result_case(
    e: Environment, *, accepted: bool = True, future_clock: bool = False
) -> tuple[DisclosureOffer, InlineDisclosureStream, datetime]:
    """Provision accepted-request custody facts without an IdP or network fixture.

    SQL is trusted fixture provisioning only. The receiver then uses its real
    context/history/origin/retention queries and atomic publication transaction.
    The separate cross-service case exercises actual authentication and claims.
    """
    now = datetime.now(UTC)
    first_receipt = now - timedelta(seconds=10)
    goal, task, request, operation, action, provider, source = (uuid4() for _ in range(7))
    until = now + timedelta(minutes=5)
    root = {"agentId": e.settings.instance_id, "goalId": str(goal)}
    context: dict[str, Any] = dict(
        kind="task",
        taskRef=dict(agentId=str(provider), taskId=str(task)),
        rootGoalRef=root,
        requestId=str(request),
        operationId=str(operation),
        completeBy=stamp(until),
    )
    definition = {"name": "test", "version": "1", "sha256": "a" * 64}
    goal_record: dict[str, Any] = dict(
        goalRef=root,
        ownerId=e.settings.owner_id,
        goalTypeRef=definition,
        kind="finite",
        revision=1,
        updatedAt=stamp(now),
        lifecycle="active",
        satisfaction={"state": "unknown"},
        priority=0,
        satisfactionCheckRefs=[definition],
        workBudget=dict(requestLimit=5, requestsUsed=1, revisionLimit=5, revisionsUsed=1),
    )
    validate_record("GoalRecord", goal_record)
    local_origin: dict[str, Any] = dict(
        authorityAgentId=e.settings.instance_id,
        artifactId=str(source),
        sha256=hashlib.sha256(b"{}").hexdigest(),
        originalOwnerId=e.settings.owner_id,
    )
    local_retention: dict[str, Any] = dict(
        originalOwnerId=e.settings.owner_id,
        collectedAt=stamp(now),
        deleteBy=stamp(until),
        classification="internal",
        sourceRefs=[],
        sourceDeleteBy=[],
        originRefs=[local_origin],
        policyRef=definition,
    )
    metadata: dict[str, Any] = dict(
        originRef=local_origin,
        retention=local_retention,
        contentClass="input",
        initialControlRetentionAllowed=True,
    )
    data = RESULT
    origin: dict[str, Any] = dict(
        authorityAgentId=str(provider),
        artifactId=str(uuid4()),
        sha256=hashlib.sha256(data).hexdigest(),
        originalOwnerId=str(uuid4()),
    )
    binding: dict[str, Any] = dict(
        actionId=str(action),
        transferId=str(uuid4()),
        senderAgentId=str(provider),
        recipientAgentId=e.settings.instance_id,
        context=context,
        dataSha256=origin["sha256"],
        purpose="task.result",
        deleteBy=stamp(until),
        completeBy=stamp(until),
        originRefs=[origin],
    )
    decisions: list[dict[str, Any]] = [
        dict(originRef=origin, disclosureId=str(uuid4()), requestSha256="b" * 64)
    ]
    offered: dict[str, Any] = {"binding": binding, "decisions": decisions}
    validate_record("DisclosureOffer", offered)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.origin_contents "
                "(artifact_id,content_sha256,metadata_sha256,revision,"
                "control_retention_allowed) VALUES (:id,:sha,:meta,1,true)"
            ),
            dict(
                id=source,
                sha=local_origin["sha256"],
                meta=hashlib.sha256(rfc8785.dumps(metadata)).hexdigest(),
            ),
        )
        connection.execute(
            text("INSERT INTO payload.origin_contents VALUES (:id,CAST(:meta AS jsonb),:data)"),
            dict(id=source, meta=rfc8785.dumps(metadata).decode(), data=b"{}"),
        )
        connection.execute(
            text(
                "INSERT INTO control.goals(goal_id,record,inherited_limits) "
                "VALUES (:id,CAST(:body AS jsonb),'[]')"
            ),
            dict(id=goal, body=rfc8785.dumps(goal_record).decode()),
        )
        connection.execute(
            text(
                "INSERT INTO control.work_searches "
                "(goal_id,operation_id,scope_id,artifact_id,name,record) VALUES "
                "(:goal,:operation,:scope,:source,'test',CAST(:body AS jsonb))"
            ),
            dict(
                goal=goal,
                operation=operation,
                scope=uuid4(),
                source=source,
                body=rfc8785.dumps({"taskRef": context["taskRef"]}).decode(),
            ),
        )
        attempt: dict[str, Any] = dict(
            state="accepted" if accepted else "pending",
            terms={
                key: context[key]
                for key in ("rootGoalRef", "requestId", "operationId", "completeBy")
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.work_attempts "
                "(action_id,goal_id,operation_id,provider_id,request_id,record,"
                "created_at,history_delete_by) VALUES "
                "(:action,:goal,:operation,:provider,:request,CAST(:body AS jsonb),"
                ":now,:until)"
            ),
            dict(
                action=action,
                goal=goal,
                operation=operation,
                provider=provider,
                request=request,
                body=rfc8785.dumps(attempt).decode(),
                now=now,
                until=until,
            ),
        )
        connection.execute(
            text("INSERT INTO payload.work_attempts VALUES (:action,CAST(:body AS jsonb),'{}')"),
            dict(
                action=action,
                body=rfc8785.dumps({"senderAgentId": e.settings.instance_id}).decode(),
            ),
        )
        encoded = rfc8785.dumps(offered)
        receipt = uuid4()
        connection.execute(
            text(
                "INSERT INTO control.disclosure_offers "
                "(receipt_id,sender_id,action_id,offer_sha256,expires_at,"
                "received_at,history_delete_by) VALUES "
                "(:receipt,:sender,:action,:digest,:until,:first,:until)"
            ),
            dict(
                receipt=receipt,
                sender=provider,
                action=action,
                digest=hashlib.sha256(encoded).hexdigest(),
                until=until,
                first=first_receipt,
            ),
        )
        connection.execute(
            text("INSERT INTO payload.disclosure_offers VALUES (:receipt,CAST(:body AS jsonb))"),
            dict(receipt=receipt, body=encoded.decode()),
        )
    collected = now + timedelta(seconds=120) if future_clock else first_receipt
    retention: dict[str, Any] = {
        **local_retention,
        "originalOwnerId": origin["originalOwnerId"],
        "originRefs": [origin],
        "collectedAt": stamp(collected),
    }
    return (
        DisclosureOffer(rfc8785.dumps(binding), rfc8785.dumps(decisions)),
        InlineDisclosureStream(data, retention, lambda: None),
        first_receipt,
    )


def test_result_cannot_extend_local_retention_with_a_future_peer_clock(
    environment: Environment,
) -> None:
    e = environment
    offer, stream, first = result_case(e, future_clock=True)
    store = ControlStore(e.pools, e.settings.model_copy(update={"result_retention_seconds": 60}))
    manifest = ReceivedResults(store, Claims()).receive(offer, stream, max_bytes=len(RESULT))
    assert datetime.fromisoformat(manifest["retention"]["collectedAt"]) <= first
    assert datetime.fromisoformat(manifest["retention"]["deleteBy"]) <= first + timedelta(
        seconds=60
    )
    # A new receiver process and a repeated future clock cannot renew custody.
    retry = InlineDisclosureStream(RESULT, stream.retention, lambda: None)
    assert ReceivedResults(store, Claims()).receive(offer, retry, max_bytes=len(RESULT)) == manifest
    with e.pools.ordinary.begin() as connection:
        content = OriginStore(store).load(connection, UUID(manifest["artifactRef"]["artifactId"]))
        assert content.data == RESULT and not content.control_retention_allowed


@pytest.mark.parametrize(("accepted", "withdraw"), [(False, False), (True, True)])
def test_unaccepted_or_withdrawn_result_never_becomes_readable(
    environment: Environment, accepted: bool, withdraw: bool
) -> None:
    e = environment
    offer, stream, _ = result_case(e, accepted=accepted)
    claims = Claims(withdraw=withdraw)
    with pytest.raises(ServiceFault, match="received_result_unbound|disclosure_unavailable"):
        ReceivedResults(e.store, claims).receive(offer, stream, max_bytes=len(RESULT))
    assert claims.calls == (2 if accepted else 0)
    origin: dict[str, Any] = offer.binding["originRefs"][0]
    local = result_artifact_id(
        e.settings.instance_id,
        UUID(offer.binding["context"]["taskRef"]["taskId"]),
        dict(
            ownerAgentId=origin["authorityAgentId"],
            artifactId=origin["artifactId"],
            sha256=origin["sha256"],
        ),
    )
    with e.pools.ordinary.begin() as connection:
        with pytest.raises(ServiceFault, match="not_found"):
            OriginStore(e.store).load(connection, local)
