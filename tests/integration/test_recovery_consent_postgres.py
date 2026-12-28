"""Capture owner consent through the installed SDK and independent distinct-UID custody.

The compatibility identities exercise existing owner authorization and real TLS
PostgreSQL roles. These tests do not qualify production OIDC authentication.
The source-loss case destroys only its disposable verified database volume.
"""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_actor, collection_call
from tools.recovery_file_collection_fixture import file_collection_call, file_collection_volume
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CONSENT_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed consent SDK, TLS PG, and distinct-UID custody",
    ),
]


@dataclass
class _Harness:
    """Bind disposable source storage, registered custody, and the actual owner SDK caller."""

    journal: RecoveryJournalFixture
    source: RestoreDrillDatabase
    operator: Engine
    volume: str
    principal: UUID
    role: str
    settings: ServiceSettings
    migrator: DatabaseSettings
    capture_policy_authority: bool = False
    capture_accounting: bool = False
    capture_action: bool = False

    def call(self, request: dict[str, Any]) -> dict[str, Any]:
        return collection_call(
            self.journal,
            self.volume,
            {
                "principalId": str(self.principal),
                "capturePolicyAuthority": self.capture_policy_authority,
                "captureAccounting": self.capture_accounting,
                "captureAction": self.capture_action,
                "actionOnly": self.capture_action,
                **request,
            },
        )

    def original(self, *, allowed: bool = False) -> tuple[UUID, str]:
        content, value = uuid4(), "consent-private-value-" + uuid4().hex
        result = self.call(
            {
                "operation": "register",
                "contentId": str(content),
                "privateValue": value,
                "classification": "consent-private-classification",
                "contentClass": "input",
                "allowControl": allowed,
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
            }
        )
        assert result.get("readable") is True, result
        return content, value

    @staticmethod
    def consent(content: UUID, revision: int, allowed: bool) -> dict[str, Any]:
        return {
            "operation": "set_consent",
            "contentId": str(content),
            "expectedRevision": revision,
            "allowed": allowed,
        }

    def records(self) -> list[dict[str, Any]]:
        return all_records(self.journal)

    def state(self, content: UUID) -> tuple[int, bool]:
        with self.operator.begin() as connection:
            revision, allowed = connection.execute(
                text(
                    "SELECT revision,control_retention_allowed FROM control.origin_contents "
                    "WHERE artifact_id=:id"
                ),
                {"id": content},
            ).one()
        return int(revision), bool(allowed)


@contextmanager
def _harness(
    name: str,
    *,
    captured_policy: bool = True,
    custody_bytes: int = 16777216,
    capture_policy_authority: bool = False,
    capture_accounting: bool = False,
    capture_action: bool = False,
    capture_session: bool = False,
) -> Iterator[_Harness]:
    journal = RecoveryJournalFixture.start(total_bytes=custody_bytes)
    source = None
    operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for producer in registry["authorities"][0]["sources"]:
            # Ticket 48: the source's journal profile also captures every inbox
            # receipt, processing and outbox change as ``delivery`` records with
            # ``accounting`` queue facts, so both scopes are always registered.
            # ``capture_accounting`` still selects the separate accounting profile.
            producer_scopes = {"accounting", "deletion", "delivery", "fencing"}
            if capture_action:
                producer_scopes.add("action")
            if capture_session:
                producer_scopes.add("session")
            if capture_policy_authority:
                producer_scopes.add("revocation")
                if producer["role"] == "producer":
                    producer["revocationFamilies"] = ["policy_activations"]
            producer["scopes"] = sorted(producer_scopes)
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal = uuid4(), uuid4()
        settings, migrator = source.provision(
            name, owner=owner.int, agent=UUID(journal.authority_id).int, network=uuid4().int
        )
        operator = create_pool(migrator, 3, control=False)
        with operator.begin() as connection:
            scopes = ["owner:artifact:manage", "owner:policy:manage"]
            if capture_policy_authority or capture_action:
                scopes.extend(["owner:approval:manage", "owner:records:read"])
            connection.execute(
                text(
                    "UPDATE control.principals SET principal_id=:id,"
                    "scopes=scopes || CAST(:scopes AS text[]) WHERE principal_id=:old"
                ),
                {"id": principal, "old": UUID(int=301), "scopes": scopes},
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="consent-capture")
        with source_profile(journal, settings) as volume:
            harness = _Harness(
                journal,
                source,
                operator,
                volume,
                principal,
                settings.database.role,
                settings,
                migrator,
                capture_policy_authority,
                capture_accounting,
                capture_action,
            )
            assert "error" not in harness.call(
                {"operation": "setup", "policy": policy, "omitProfile": not captured_policy}
            )
            yield harness
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()


def test_consent_transition_survives_source_volume_loss_without_private_content() -> None:
    with _harness("consent_source_loss") as h:
        content, value = h.original()
        request = h.consent(content, 1, True)
        accepted = h.call(request)
        assert accepted == {"artifactId": str(content), "revision": 2, "allowed": True}
        records = h.records()
        transitions = [
            entry
            for entry in records
            if entry["record"]["data"].get("kind") == "content_consent_changed"
        ]
        assert len(transitions) == 1
        transition = transitions[0]["record"]["data"]
        assert transition["beforeAllowed"] is False and transition["allowed"] is True
        assert transition["beforeRevision"] == 1 and transition["afterRevision"] == 2
        assert transition["captureMode"] == "prior_intent"
        assert h.call(request) == accepted
        assert h.records() == records
        encoded = json.dumps(records)
        assert value not in encoded and "consent-private-classification" not in encoded
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert "error" not in restored, restored
        assert restored["records"] == records
        assert restored["checkpoint"]["coverageScopes"] == []


def test_unpublished_grant_is_denied_and_retry_preserves_a_later_owner_revocation() -> None:
    with _harness("consent_publication") as h:
        content, _ = h.original()
        request = h.consent(content, 1, True)
        assert h.call(request | {"interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        assert h.state(content) == (2, True)
        assert h.call({"operation": "read_consent", "contentId": str(content)}) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
        denied = h.call(h.consent(content, 2, False))
        assert denied == {"artifactId": str(content), "revision": 3, "allowed": False}
        assert h.call(request) == {"artifactId": str(content), "revision": 2, "allowed": True}
        assert h.state(content) == (3, False)
        assert h.call({"operation": "read_consent", "contentId": str(content)}) == {
            "revision": 3,
            "allowed": False,
        }
        assert h.call(request | {"allowed": False}) == {"error": "conflict", "status": 409}


def test_reclaim_keeps_each_withdrawal_and_the_current_consent() -> None:
    """Only a replaced grant goes; capture stays required and the answers stay the same."""
    with _harness("consent_reclaim") as h:
        content, _ = h.original()
        for revision, allowed in ((1, True), (2, False), (3, True)):
            assert h.call(h.consent(content, revision, allowed))["revision"] == revision + 1
        waiting, _ = h.original()
        assert h.call(h.consent(waiting, 1, True) | {"interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }

        def kept(identifier: UUID) -> list[int]:
            with h.operator.begin() as connection:
                return list(
                    connection.execute(
                        text(
                            "SELECT before_revision FROM control.recovery_consent_outbox "
                            "WHERE content_id=:id ORDER BY before_revision"
                        ),
                        {"id": identifier},
                    ).scalars()
                )

        def refused(revision: int, reason: str) -> None:
            with h.operator.begin() as connection:
                row = connection.execute(
                    text(
                        "SELECT transaction_id,terminal_receipt->>'recordHash' AS digest "
                        "FROM control.recovery_consent_outbox "
                        "WHERE content_id=:id AND before_revision=:revision"
                    ),
                    {"id": content, "revision": revision},
                ).one()
                batch = {
                    "kind": "consent",
                    "keys": [row.transaction_id],
                    "hashes": [row.digest],
                    "operation": uuid4(),
                }
                outer = connection.begin_nested()
                connection.execute(SAVE, batch)
                _refused(connection, RECLAIM, batch, reason)
                outer.rollback()

        refused(2, "premature_relay_reclaim")
        refused(3, "premature_relay_reclaim")
        assert h.call({"operation": "reclaim_consent"}) == {"reclaimed": True}
        assert kept(content) == [2, 3]
        assert kept(waiting) == [1]
        assert h.call({"operation": "read_consent", "contentId": str(content)}) == {
            "revision": 4,
            "allowed": True,
        }
        # The current grant and the withdrawal still answer an exact retry.
        assert h.call(h.consent(content, 3, True))["revision"] == 4
        assert h.call(h.consent(content, 2, False))["revision"] == 3
        assert h.call(h.consent(content, 1, True)) == {"error": "conflict", "status": 409}
        assert h.call(h.consent(content, 4, False))["revision"] == 5
        assert h.state(content) == (5, False)


def test_forged_local_terminal_cannot_make_an_unpublished_grant_usable() -> None:
    with _harness("consent_forgery") as h:
        content, _ = h.original()
        assert h.call(h.consent(content, 1, True) | {"interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        before = h.records()
        assert h.call(
            {
                "operation": "corruptConsentPublicationMarker",
                "contentId": str(content),
            }
        ) == {"corrupted": True}
        refused = h.call({"operation": "read_consent", "contentId": str(content)})
        assert refused.get("status") in {400, 403}, refused
        assert h.records() == before


def test_custody_outage_denies_grants_and_preserves_an_explicit_local_denial_gap() -> None:
    with _harness("consent_custody_outage") as h:
        content, _ = h.original(allowed=True)
        h.journal.pause_custodian()
        try:
            grant = h.call(h.consent(content, 1, True))
            assert grant.get("status") == 503, grant
            assert h.state(content) == (1, True)
            denied = h.call(h.consent(content, 1, False))
            assert denied == {"error": "journal_capture_gap", "status": 503}
            assert h.state(content) == (2, False)
            assert h.call({"operation": "read_consent", "contentId": str(content)}) == {
                "revision": 2,
                "allowed": False,
            }
        finally:
            h.journal.resume_custodian()
        assert h.call({"operation": "publish_consent"}) == {"pending": True}
        transitions = [
            entry["record"]["data"]
            for entry in h.records()
            if entry["record"]["data"].get("kind") == "content_consent_changed"
        ]
        assert len(transitions) == 1
        assert transitions[0]["captureMode"] == "observed_denial"
        assert transitions[0]["allowed"] is False
        before = h.records()
        assert h.call(h.consent(content, 1, False)) == {
            "error": "journal_capture_gap",
            "status": 503,
        }
        assert h.records() == before
        assert h.state(content) == (2, False)


@pytest.mark.parametrize("exhausted", ["relays", "control"])
def test_healthy_custody_cannot_make_storage_exhaustion_block_owner_withdrawal(
    exhausted: str,
) -> None:
    with _harness("consent_storage_full") as h:
        content, _ = h.original(allowed=True)
        with h.operator.begin() as connection:
            if exhausted == "control":
                connection.execute(
                    text("UPDATE control.storage_usage SET control_bytes=134217728 WHERE singleton")
                )
            else:
                # Populate only disposable source progress through the operator
                # role. Independent custody remains genuine and available.
                connection.execute(
                    text(
                        "INSERT INTO control.recovery_consent_outbox(content_id,before_revision,"
                        "after_revision,transaction_id,binding_sha256,capsule,mutation_xid,"
                        "local_gap) "
                        "SELECT CAST(:id AS uuid),n,n+1,gen_random_uuid(),repeat('a',64),"
                        "jsonb_build_object('kind','content_consent_changed','intentHash',repeat('0',64),"
                        "'contentId',:id,'contentSha256',repeat('a',64),'metadataSha256',repeat('b',64),"
                        "'beforeRevision',n,'afterRevision',n+1,'beforeAllowed',true,'allowed',false,"
                        "'captureMode','observed_denial'),pg_current_xact_id()::text,true "
                        "FROM generate_series(2,4097) n"
                    ),
                    {"id": str(content)},
                )
        denied = h.call(h.consent(content, 1, False))
        assert denied == {"error": "journal_capture_gap", "status": 503}
        assert h.state(content) == (2, False)
        with h.operator.begin() as connection:
            assert connection.execute(
                text("SELECT capture_gap FROM control.recovery_consent_health WHERE singleton")
            ).scalar_one()


def test_removed_profile_cannot_grant_consent_or_bypass_the_owning_sql_guard() -> None:
    with _harness("consent_profile_removed") as h:
        content, _ = h.original(allowed=True)
        before = h.records()
        refused = h.call(h.consent(content, 1, False) | {"principalId": str(uuid4())})
        assert refused.get("status") == 403, refused
        assert h.state(content) == (1, True) and h.records() == before
        assert h.call(h.consent(content, 1, False) | {"omitProfile": True}) == {
            "error": "journal_capture_gap",
            "status": 503,
        }
        assert h.state(content) == (2, False)
        assert h.call(h.consent(content, 2, True) | {"omitProfile": True}) == {
            "error": "journal_profile_required",
            "status": 503,
        }
        assert h.call(
            {
                "operation": "uncaptured_consent",
                "contentId": str(content),
                "allowed": True,
            }
        ) == {"refused": True}
        assert h.state(content) == (2, False)
        assert h.records() == before


def test_file_only_enrollment_still_requires_consent_capture_after_profile_removal() -> None:
    with _harness("consent_file_profile") as h, file_collection_volume(h.journal) as files:
        content = uuid4()
        uploaded = file_collection_call(
            h.journal,
            h.volume,
            files,
            {
                "principalId": str(h.principal),
                "contentId": str(content),
                "privateValue": "consent-file-private-value",
                "repeat": 1,
                "classification": "internal",
                "contentClass": "input",
                "allowControl": True,
                "mediaType": "application/octet-stream",
                "context": {
                    "kind": "goal",
                    "goalRef": {
                        "agentId": h.journal.authority_id,
                        "goalId": str(uuid4()),
                    },
                },
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
            },
        )
        assert "error" not in uploaded, uploaded
        with h.operator.begin() as connection:
            assert connection.execute(
                text(
                    "SELECT NOT EXISTS(SELECT 1 FROM control.recovery_collection_enrollment) "
                    "AND EXISTS(SELECT 1 FROM control.recovery_file_collection_enrollment)"
                )
            ).scalar_one()
        assert h.call(h.consent(content, 1, False) | {"omitProfile": True}) == {
            "error": "journal_capture_gap",
            "status": 503,
        }
        assert h.state(content) == (2, False)
        assert h.call(h.consent(content, 2, True) | {"omitProfile": True}) == {
            "error": "journal_profile_required",
            "status": 503,
        }
        assert h.state(content) == (2, False)


@pytest.mark.parametrize("conflicting", [False, True])
def test_concurrent_consent_calls_never_apply_the_same_revision_twice(conflicting: bool) -> None:
    with _harness("consent_concurrent") as h:
        content, _ = h.original()
        first = h.consent(content, 1, True)
        second = h.consent(content, 1, not conflicting)
        with ThreadPoolExecutor(max_workers=2) as executor:
            pending = [executor.submit(h.call, request) for request in (first, second)]
            results = [request.result(timeout=30) for request in pending]
        revision, allowed = h.state(content)
        assert revision == 2
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.recovery_consent_outbox WHERE content_id=:id"
                    ),
                    {"id": content},
                ).scalar_one()
                == 1
            )
        if conflicting:
            accepted = [result for result in results if "error" not in result]
            assert len(accepted) <= 1
            if accepted:
                assert accepted[0]["allowed"] == allowed
            assert any(result.get("status") in {409, 503} for result in results)
        else:
            assert results == [{"artifactId": str(content), "revision": 2, "allowed": True}] * 2


def test_precommit_source_loss_preserves_the_first_intent_and_exact_cas_retry() -> None:
    gate_key = 74104114
    with _harness("consent_precommit") as h:
        content, _ = h.original()
        with h.operator.begin() as connection:
            connection.execute(
                text(f"""
                CREATE FUNCTION control.consent_fault_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    PERFORM pg_advisory_xact_lock({gate_key}); RETURN NEW;
                END $$;
                CREATE TRIGGER consent_fault AFTER UPDATE ON control.origin_contents
                    FOR EACH ROW EXECUTE FUNCTION control.consent_fault_gate();
            """)
            )
        gate = h.operator.connect().execution_options(isolation_level="AUTOCOMMIT")
        try:
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            request = h.consent(content, 1, True) | {"principalId": str(h.principal)}
            with collection_actor(h.journal, h.volume, request) as actor:
                blocked = None
                until = time.monotonic() + 15
                while time.monotonic() < until:
                    with h.operator.begin() as connection:
                        blocked = connection.execute(
                            text(
                                "SELECT a.pid FROM pg_locks l JOIN pg_stat_activity a "
                                "ON a.pid=l.pid "
                                "WHERE l.locktype='advisory' AND l.objid=:key AND NOT l.granted "
                                "AND a.usename=:role"
                            ),
                            {"key": gate_key, "role": h.role},
                        ).scalar_one_or_none()
                    if blocked is not None or actor.process.poll() is not None:
                        break
                    time.sleep(0.05)
                assert blocked is not None
                before = h.records()
                assert before[-1]["record"]["phase"] == "intent"
                assert h.state(content) == (1, False)
                actor.kill()
            assert h.state(content) == (1, False)
            gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            assert h.call(request) == {"artifactId": str(content), "revision": 2, "allowed": True}
            after = h.records()
            assert len(after) == len(before) + 1
            assert after[-2] == before[-1]
            assert after[-1]["record"]["data"]["intentHash"] == before[-1]["recordHash"]
        finally:
            gate.close()
