"""Run an installed disclosure sender against the real peer and custody services."""

from __future__ import annotations

import json
from typing import Any

from mycelial.identity import ServiceTokenClient
from tools.recovery_capture_fixture import run_captured_source_sdk
from tools.recovery_journal_fixture import RecoveryJournalFixture

_SENDER = """
import hashlib
import json
import ssl
import sys
from datetime import datetime
from pathlib import Path
from uuid import UUID

from joserfc.jwk import ECKey, RSAKey
from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import AuthorityStore, LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.disclosure_broker import DisclosureBroker, DisclosureScope, DisclosureTarget
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.goals import GoalStore
from mycelial.services.network_client import NetworkClient
from mycelial.services.recovery_action_change_base import action_change_id
from mycelial.services.recovery_journal import (
    ClientProfile, JournalClient, action_change_transaction_id,
)
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore

request = json.load(sys.stdin)
action = UUID(request["actionId"])
transfer = UUID(request["transferId"])
artifact = UUID(request["artifactId"])
recipient = UUID(request["recipientId"])
source = Path("/source")
profile_path = Path("/producer/profile.json")
settings = ServiceSettings.model_validate_json((source / "settings.json").read_bytes())
settings = settings.model_copy(update={"recovery_action_journal_profile": str(profile_path)})
agent = UUID(settings.instance_id)
tls = ssl.create_default_context(cafile=str(source / "database.crt"))

def session(name):
    credential = json.loads((source / (name + ".json")).read_bytes())
    return ServiceTokenClient(
        credential["clientId"], credential["endpoint"],
        RSAKey.import_key(credential["assertion"]), ECKey.import_key(credential["proof"]), tls=tls,
    )

if request.get("holdClaim"):
    original = JournalClient.commit_intent

    def hold_claim(client, receipt, capsule):
        plan = getattr(capsule, "plan", None)
        if getattr(plan, "operation", None) == "disclosure_send_claimed":
            raise ServiceFault("journal_unavailable")
        return original(client, receipt, capsule)

    JournalClient.commit_intent = hold_claim

sender_auth = session("disclosure-sender")
network_auth = session("disclosure-network")
client = DisclosureClient(settings.public_origin, agent, sender_auth, tls=tls)
network = NetworkClient(request["networkOrigin"], UUID(settings.network_id), network_auth, tls=tls)
pools = DatabasePools(settings.database, settings.kind)
store = ControlStore(pools, settings)
goals = GoalStore(store)
authority = LiveAuthority(
    AuthorityStore(store), network, issuer=request["issuer"],
    principal=UUID(request["networkPrincipal"]),
)
session_handle = object()
scope = DisclosureScope(
    UUID(request["scopeId"]),
    AuthenticatedIdentity(UUID(request["senderPrincipal"]), agent, "compatibility", "fresh"),
    request["context"],
    recipient,
    datetime.fromisoformat(request["startedAt"]),
    datetime.fromisoformat(request["completeBy"]),
    frozenset({artifact}),
    frozenset({"work"}),
)

def context(connection, supplied):
    if supplied is not session_handle:
        raise ServiceFault("context_unavailable", 403)
    goal = goals.load(connection, UUID(request["context"]["goalRef"]["goalId"]))["record"]
    if goal["lifecycle"] not in {"active", "blocked"}:
        raise ServiceFault("context_unavailable", 403)
    goals.policy.require_definition(connection, "goal_type", goal["goalTypeRef"], pinned=True)
    return scope

observed = []

def deliver(offer, stream):
    # Check signed custody from the actual target callback before handing it bytes.
    profile = ClientProfile.model_validate_json(profile_path.read_bytes())
    change = action_change_id(action, "disclosure_send_claimed", 1)
    transaction = action_change_transaction_id(
        profile.authorityRef, profile.streamId, profile.epoch,
        profile.serviceId, profile.keyId, str(change),
    )
    with JournalClient(profile_path) as journal:
        proof = journal.read_transaction(transaction)
    if proof.state != "committed" or proof.terminalReceipt is None:
        raise ServiceFault("test_unpublished_dispatch_claim")
    observed.append({
        "claimSequence": proof.terminalReceipt.sequence,
        "dataSha256": hashlib.sha256(stream.read()).hexdigest(),
    })

broker = DisclosureBroker(
    store, {agent: client},
    target=DisclosureTarget(recipient, deliver),
    authority=authority, context_authority=context, compatibility_only=True,
)
try:
    if request["operation"] == "prepare":
        offer = broker.prepare(session_handle, action, transfer, artifact, purpose="work")
        print(json.dumps({"binding": offer.binding, "decisions": offer.decisions}))
    elif request["operation"] == "dispatch":
        record = broker.dispatch(session_handle, action)
        print(json.dumps({
            "state": record.state, "outcome": record.outcome,
            "claimId": str(record.dispatch_claim_id), "observed": observed,
        }))
    else:
        raise ValueError("test_disclosure_operation_invalid")
except ServiceFault as error:
    print(json.dumps({"error": error.code, "status": error.status, "observed": observed}))
finally:
    pools.close()
    network.close()
    network_auth.close()
    client.close()
    sender_auth.close()
"""


def source_token_file(session: ServiceTokenClient) -> str:
    """Provision only the chosen fixture principal's ephemeral credential."""
    return json.dumps(
        {
            "clientId": session.client_id,
            "endpoint": session.endpoint,
            "assertion": session.assertion_key.as_dict(private=True),
            "proof": session.proof_key.as_dict(private=True),
        }
    )


def disclosure_as_source(
    journal: RecoveryJournalFixture, settings_volume: str, request: dict[str, Any]
) -> dict[str, Any]:
    """Exercise the installed compatibility boundary under the registered source UID."""
    return run_captured_source_sdk(
        journal, settings_volume, _SENDER, content=json.dumps(request), timeout=90
    )
