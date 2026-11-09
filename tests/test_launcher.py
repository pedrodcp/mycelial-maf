"""Exercise the operator catalog boundary independently of a Docker installation."""

import json
from pathlib import Path

import pytest

from mycelial.launcher import LauncherCatalog
from mycelial.services.settings import ServiceFault


@pytest.mark.acceptance("A52", "A79")
def test_catalog_rejects_arbitrary_launch_options(tmp_path: Path) -> None:
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps({"version": 1, "handlers": [{"command": "sh", "mounts": ["/"]}]}))
    path.chmod(0o600)
    with pytest.raises(ServiceFault, match="invalid_launcher_catalog"):
        LauncherCatalog(path)
