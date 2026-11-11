"""Exercise private artifact storage without interpreting content or host paths."""

from pathlib import Path

import pytest

from mycelial.services.artifacts import ArtifactLimits, PrivateVolume
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A19", "A72", "A80")


def test_private_volume_rejects_symlink_root_and_public_permissions(tmp_path: Path) -> None:
    root = tmp_path / "private"
    root.mkdir(mode=0o700)
    link = tmp_path / "link"
    link.symlink_to(root, target_is_directory=True)
    with pytest.raises(ServiceFault, match="artifact_storage_unavailable"):
        PrivateVolume(link)
    root.chmod(0o755)
    with pytest.raises(ServiceFault, match="artifact_storage_unavailable"):
        PrivateVolume(root)


def test_limits_may_tighten_but_never_expand_reference_bounds() -> None:
    assert ArtifactLimits().object_bytes == 67108864
    with pytest.raises(ValueError, match="invalid_artifact_limits"):
        ArtifactLimits(concurrent=3)
    with pytest.raises(ValueError, match="invalid_artifact_limits"):
        ArtifactLimits(chunk_bytes=65537)
