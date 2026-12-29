"""Every real-service test file belongs to exactly one qualification group."""

from __future__ import annotations

import pytest

from tools.integration_shard import RESTRICTED, opt_ins, service_tests, shard


def test_groups_cover_each_file_once_and_stay_balanced() -> None:
    groups = [shard(index, 16) for index in range(1, 17)]
    files = [path for group in groups for path in group]
    assert sorted(files) == sorted(service_tests())
    assert len(files) == len(set(files))
    assert all(groups)


def test_restricted_worker_tests_keep_their_own_workflow() -> None:
    assert not [path for path in service_tests() if "restricted" in path.name]
    assert RESTRICTED not in opt_ins()
    assert "MYCELIAL_WORK_INTEGRATION" in opt_ins()


@pytest.mark.parametrize("index", [0, 17])
def test_an_unknown_group_is_refused(index: int) -> None:
    with pytest.raises(ValueError, match="between 1 and"):
        shard(index, 16)
