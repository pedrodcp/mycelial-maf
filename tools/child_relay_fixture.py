"""Produce authentic published delegation relays from a fixture-only custody key.

The receipts carry real Ed25519 signatures and bindings, so product code verifies
them in full. No custodian process runs: this measures and tests verification of
stored relays, and never stands in for custody qualification.
"""

from __future__ import annotations

import base64
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mycelial.services.recovery_child_change_types import ChildChangePlan, DelegationState
from mycelial.services.recovery_journal import (
    RECEIPT_DOMAIN,
    AppendReceipt,
    AuthorityRef,
    ChildChangeCapsule,
    authority_completion_hash,
    child_change_binding,
    child_change_transaction_id,
    sign,
    unsigned,
)
from tools.identity_fixture import write_private


def _public(key: Ed25519PrivateKey) -> str:
    return base64.b64encode(key.public_key().public_bytes_raw()).decode("ascii")


@dataclass
class ChildRelayFixture:
    """Hold one fixture custody key and the profile that trusts it."""

    path: Path
    agent: str
    stream: str
    service: str
    key: Ed25519PrivateKey
    sequence: int = 0

    @classmethod
    def create(cls, directory: Path, agent: str) -> ChildRelayFixture:
        """Write a protected client profile that names a different custodian UID."""
        fixture = cls(
            directory / "child-relay-profile.json",
            agent,
            str(uuid4()),
            str(uuid4()),
            Ed25519PrivateKey.generate(),
        )
        profile = {
            "version": 1,
            "socketPath": "/nonexistent/custody.sock",
            "custodianUid": os.getuid() + 1,
            "authorityRef": {"kind": "agent", "id": agent},
            "streamId": fixture.stream,
            "epoch": 1,
            "registryRevision": 1,
            "serviceId": fixture.service,
            "keyId": "source-key",
            "signingKeyFile": "/nonexistent/source.key",
            "recordKeys": [
                {"keyId": "record-key", "publicKey": _public(fixture.key), "state": "active"}
            ],
            "checkpointKeys": [
                {
                    "keyId": "checkpoint-key",
                    "publicKey": _public(Ed25519PrivateKey.generate()),
                    "state": "active",
                }
            ],
            "minimumCheckpointRevision": 0,
            "minimumHeadSequence": 0,
            "minimumHeadHash": "0" * 64,
        }
        write_private(fixture.path, json.dumps(profile))
        return fixture

    def _receipt(
        self,
        phase: Literal["intent", "commit"],
        transaction: str,
        binding: str,
        completion: str | None = None,
    ) -> AppendReceipt:
        self.sequence += 1
        receipt = AppendReceipt(
            authorityRef=AuthorityRef(kind="agent", id=self.agent),
            streamId=self.stream,
            epoch=1,
            transactionId=transaction,
            phase=phase,
            sequence=self.sequence,
            recordHash=os.urandom(32).hex(),
            bindingSha256=binding,
            completionSha256=completion,
            keyId="record-key",
        )
        return receipt.model_copy(
            update={"signature": sign(self.key, RECEIPT_DOMAIN, unsigned(receipt))}
        )

    def finished(self, parent: UUID, action: UUID, *, profile_sha256: str) -> dict[str, Any]:
        """Return the row of one published S1 record: the child finished for this parent."""
        before = DelegationState(
            parentTaskId=str(parent),
            actionId=str(action),
            requestId=str(uuid4()),
            providerId=str(uuid4()),
            claimed=True,
            stopKind="none",
            childState="uncertain",
        )
        after = before.model_copy(
            update={
                "childState": "finished",
                "childTaskId": str(uuid4()),
                "childExternalEffectState": "none",
                "rootReconciled": True,
                "providerRevision": 3,
                "providerSha256": "c" * 64,
            }
        )
        plan = ChildChangePlan(
            operation="child_observed",
            changeId=str(uuid4()),
            subjectId=str(action),
            mandatory=False,
            before=before,
        )
        transaction = child_change_transaction_id(
            AuthorityRef(kind="agent", id=self.agent),
            self.stream,
            1,
            self.service,
            "source-key",
            plan.changeId,
        )
        binding = child_change_binding(plan)
        intent = self._receipt("intent", transaction, binding)
        capsule = ChildChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after)
        terminal = self._receipt("commit", transaction, binding, authority_completion_hash(capsule))
        return {
            "change_id": UUID(plan.changeId),
            "family": plan.family,
            "subject": action,
            "profile_sha256": profile_sha256,
            "capsule": capsule.model_dump(mode="json"),
            "intent_receipt": intent.model_dump(mode="json"),
            "terminal_receipt": terminal.model_dump(mode="json"),
        }
