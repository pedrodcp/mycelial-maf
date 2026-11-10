"""Exercise the installed delegation boundary with independently fixed lineage examples."""

from datetime import UTC, datetime
from uuid import UUID

import pytest

from mycelial.services.delegation import DelegationBounds
from mycelial.services.settings import ServiceFault


def test_descendant_cannot_revisit_a_provider_or_extend_parent_deadline() -> None:
    bounds = DelegationBounds(
        providers=(UUID(int=1), UUID(int=2)),
        complete_by=datetime(2026, 11, 9, 17, tzinfo=UTC),
        depth_limit=3,
    )
    bounds.check(UUID(int=3), datetime(2026, 11, 9, 16, tzinfo=UTC))
    with pytest.raises(ServiceFault, match="delegation_cycle"):
        bounds.check(UUID(int=1), datetime(2026, 11, 9, 16, tzinfo=UTC))
    with pytest.raises(ServiceFault, match="parent_task_authority_unavailable"):
        bounds.check(UUID(int=3), datetime(2026, 11, 9, 18, tzinfo=UTC))
    with pytest.raises(ServiceFault, match="delegation_depth"):
        DelegationBounds(
            providers=(UUID(int=1), UUID(int=2), UUID(int=3)),
            complete_by=bounds.complete_by,
            depth_limit=3,
        ).check(UUID(int=4), bounds.complete_by)
