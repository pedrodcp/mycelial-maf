"""Inject adversarial result-return traffic at the actual HTTPS/owner SDK boundaries."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest

from mycelial.identity import create_dpop_proof
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifact_transfer_client import ArtifactTransferClient
from mycelial.services.disclosure_broker import DisclosureBroker, DisclosureOffer
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.received_results import MAX_RESULT_BYTES, result_artifact_id
from mycelial.services.settings import ServiceFault
from tests.integration.reference_environment import ReferenceEnvironment
from tests.integration.test_artifact_transfer_postgres import chunks, redeclare


@dataclass(repr=False)
class ResultTransferProbe:
    """Keep one actual transfer and the independently provisioned owner/peer controls together."""

    demo: ReferenceEnvironment
    task: dict[str, Any]
    content: RegisteredContent
    origins: OriginStore
    owner: AuthenticatedIdentity
    broker: DisclosureBroker
    session: object
    offers: DisclosureClient
    client: ArtifactTransferClient

    def declaration(self, offer: DisclosureOffer) -> dict[str, Any]:
        """Bind the declaration to this exact offered broker action, not a retained older offer."""
        return dict(
            commandId=offer.binding["actionId"],
            artifactId=str(self.content.artifact_id),
            context=offer.binding["context"],
            sizeBytes=len(self.content.data),
            contentSha256=self.content.origin_ref["sha256"],
            mediaType="application/json",
            retention=self.content.retention,
        )

    def absent(self) -> None:
        """Ask the actual requester owner's SDK; failed transfers must expose no content."""
        source = {
            "ownerAgentId": self.content.origin_ref["authorityAgentId"],
            "artifactId": str(self.content.artifact_id),
            "sha256": self.content.origin_ref["sha256"],
        }
        local = result_artifact_id(
            self.demo.work.root_settings.instance_id, UUID(self.task["taskRef"]["taskId"]), source
        )
        with pytest.raises(ServiceFault, match="not_found"):
            self.demo.work.disclosure.origins.read(self.demo.work.disclosure.case[2], local)

    def fresh(self) -> UUID:
        """Prepare a new action with new original decisions; a spent action never runs again."""
        action = uuid4()
        offer = self.broker.prepare(
            self.session, action, action, self.content.artifact_id, purpose="task.result"
        )
        self.offers.offer({"binding": offer.binding, "decisions": offer.decisions})
        return action

    def run(
        self, action: UUID, offer: DisclosureOffer, *, revoke: bool
    ) -> tuple[UUID, dict[str, Any] | None]:
        """Check admission, bad bytes and duplicate/revocation races before final send."""
        declared = self.declaration(offer)
        with pytest.raises(ServiceFault, match="conflict"):
            self.client.declare(declared)
        self.offers.offer({"binding": offer.binding, "decisions": offer.decisions})
        with pytest.raises(ServiceFault, match="payload_too_large"):
            self.client.declare({**declared, "sizeBytes": MAX_RESULT_BYTES + 1})
        bad_context = {
            **declared["context"],
            "taskRef": {**self.task["taskRef"], "taskId": str(uuid4())},
        }
        with pytest.raises(ServiceFault, match="conflict|forbidden"):
            self.client.declare({**declared, "context": bad_context})
        e = self.demo.work
        fixture = e.disclosure.case[0].fixture
        wrong = ArtifactTransferClient(
            e.root_settings.public_origin,
            UUID(e.root_settings.instance_id),
            e.requester,
            tls=fixture.tls,
        )
        try:
            with pytest.raises(ServiceFault, match="conflict|forbidden"):
                wrong.declare(declared)
        finally:
            wrong.close()
        self.client.declare(declared)
        uri = f"{self.client.base}/{self.content.artifact_id}/content"
        token = self.client.session.fetch_token("peer:task:read")
        proof = create_dpop_proof(
            self.client.session.proof_key, "PUT", uri, access_token=token.value
        )
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as anonymous:
            denied = anonymous.put(
                uri,
                content=self.content.data,
                headers={
                    "Authorization": "DPoP " + token.value,
                    "DPoP": proof,
                    "Content-Type": "application/octet-stream",
                },
            )
        assert denied.status_code in {401, 403}
        self.absent()
        tampered = bytes([self.content.data[0] ^ 1]) + self.content.data[1:]
        with pytest.raises(ServiceFault):
            self.client.upload(declared, chunks(tampered))
        self.absent()
        half = max(1, len(self.content.data) // 2)
        calls = 0

        def interrupted() -> bytes:
            nonlocal calls
            calls += 1
            if calls > 1:
                raise ServiceFault("synthetic_sender_abort")
            return self.content.data[:half]

        redeclare(self.client, declared)
        with pytest.raises(ServiceFault):
            self.client.upload(declared, interrupted)
        self.absent()
        redeclare(self.client, declared)
        entered, release = threading.Event(), threading.Event()
        calls = 0

        def interleaved() -> bytes:
            nonlocal calls
            calls += 1
            if calls == 1:
                return self.content.data[:half]
            if calls == 2:
                entered.set()
                if not release.wait(15):
                    raise ServiceFault("synthetic_interleave_timeout")
                return self.content.data[half:]
            return b""

        with ThreadPoolExecutor(max_workers=1) as pool:
            uploading = pool.submit(self.client.upload, declared, interleaved)
            try:
                assert entered.wait(15)
                self.absent()
                if revoke:
                    current = self.origins.read(self.owner, self.content.artifact_id)
                    self.origins.set_consent(
                        self.owner,
                        current.artifact_id,
                        expected_revision=current.revision,
                        allowed=False,
                    )
                else:
                    duplicate = ArtifactTransferClient(
                        e.root_settings.public_origin,
                        UUID(e.root_settings.instance_id),
                        self.client.session,
                        tls=fixture.tls,
                    )
                    try:
                        with pytest.raises(ServiceFault, match="conflict"):
                            duplicate.declare(declared)
                        with pytest.raises(ServiceFault):
                            duplicate.upload(declared, chunks(self.content.data))
                    finally:
                        duplicate.close()
            finally:
                release.set()
            if revoke:
                with pytest.raises(ServiceFault):
                    uploading.result(timeout=30)
                self.absent()
            else:
                manifest = uploading.result(timeout=30)
                assert manifest["state"] == "available"
                print(
                    "reference: interrupted/tampered/duplicate result transfers checked", flush=True
                )
                return action, manifest
        current = self.origins.read(self.owner, self.content.artifact_id)
        self.origins.set_consent(
            self.owner, current.artifact_id, expected_revision=current.revision, allowed=True
        )
        action = self.fresh()
        print(
            "reference: mid-stream original revocation refused, fresh action prepared", flush=True
        )
        return action, None
