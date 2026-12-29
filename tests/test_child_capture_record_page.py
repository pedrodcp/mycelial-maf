"""The public custody reader accepts agent child records and nothing broader (ticket 46).

Child records name their owning row (``work_attempts`` or ``goal_work``) by its
subject ID. Before this fix the reader's page check accepted only the earlier
entity families, so any agent journal holding a child record could no longer be
read by the reader or restore (``journal_identity_mismatch``).
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from mycelial.services.recovery_journal import (
    AuthorityRef,
    ChildChangeCapsule,
    RecordPage,
    _record_page,
)
from mycelial.services.settings import ServiceFault
from tests.test_child_capture import AUTHORITY, STREAM, _Chain, _intent, _pair


def _check(chain: _Chain, authority: AuthorityRef = AUTHORITY) -> None:
    signed = [record for record, _ in chain.records]
    profile = SimpleNamespace(
        authorityRef=authority,
        streamId=STREAM,
        epoch=1,
        identity_epoch=1,
        minimumHeadSequence=0,
        minimumHeadHash="0" * 64,
        recordKeys=[SimpleNamespace(keyId="record-1", publicKey=chain.public)],
    )
    request = SimpleNamespace(operation="records", afterSequence=0, limit=64)
    # model_construct: a network page cannot even be built from agent records; the
    # reader must still refuse child entities if such a page were presented.
    page = RecordPage.model_construct(
        authorityRef=authority,
        streamId=STREAM,
        epoch=1,
        afterSequence=0,
        previousHash="0" * 64,
        headSequence=len(signed),
        headHash=signed[-1].recordHash,
        records=signed,
    )
    _record_page(profile, request, page)  # type: ignore[arg-type]


def test_reader_accepts_an_agent_page_with_attempt_child_records() -> None:
    chain, plan, after = _pair()
    intent = chain.append(_intent(plan), phase="intent")
    chain.append(
        ChildChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after), phase="commit"
    )
    _check(chain)


def test_reader_rejects_child_entities_under_a_network_authority() -> None:
    chain, plan, _after = _pair()
    chain.append(_intent(plan), phase="intent")
    # The same signed page presented as a network authority's stream is refused.
    network = AuthorityRef(kind="network", id=AUTHORITY.id)
    with pytest.raises(ServiceFault, match="journal_identity_mismatch"):
        _check(chain, network)
