"""Exercise the process-wide import boundary through fresh SDK/CLI processes."""

from __future__ import annotations

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

pytestmark = pytest.mark.acceptance("A81", "A85")


def test_sdk_denies_legacy_jose_import() -> None:
    result = subprocess.run(
        [sys.executable, "-c", "import mycelial; import authlib.jose"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode != 0
    assert "Legacy JOSE is prohibited" in result.stderr


def test_cli_reports_installed_version() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "mycelial", "--version"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == "mycelial 0.1.0.dev0"


@pytest.mark.parametrize(
    "source",
    [
        "import authlib.jose; import mycelial",
        "import mycelial; from authlib import jose",
        "import mycelial; from importlib import import_module; "
        "import_module('authlib.jose.rfc7519')",
        "import mycelial; __import__('authlib.jose')",
    ],
)
def test_import_guard_rejects_prior_and_dynamic_imports(source: str) -> None:
    result = subprocess.run(
        [sys.executable, "-c", source],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode != 0
    assert "Legacy JOSE is prohibited" in result.stderr


def test_guard_preserves_typed_joserfc_and_selected_oauth_paths() -> None:
    source = """
import mycelial
from authlib.integrations.httpx_client import AsyncOAuth2Client
from authlib.oauth2.rfc7523 import PrivateKeyJWT
from joserfc import jwt
from joserfc.jwk import RSAKey
key = RSAKey.generate_key(2048)
token = jwt.encode({'alg': 'RS256'}, {'sub': 'synthetic-build-probe'}, key, algorithms=['RS256'])
assert jwt.decode(token, key, algorithms=['RS256']).claims['sub'] == 'synthetic-build-probe'
mycelial.install_legacy_jose_guard()
"""
    result = subprocess.run(
        [sys.executable, "-c", source],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_guard_survives_concurrent_fresh_processes_and_restart() -> None:
    source = "import mycelial; from importlib import import_module; import_module('authlib.jose')"

    def attempt(_: int) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-c", source],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(attempt, range(4)))
    results.append(attempt(4))
    assert all(result.returncode != 0 for result in results)
    assert all("Legacy JOSE is prohibited" in result.stderr for result in results)


@pytest.mark.parametrize(
    "code",
    [
        "from authlib import jose\n",
        "import authlib.jose as legacy\n",
        "from authlib.jose.rfc7519 import JWTClaims\n",
        "from authlib import *\n",
        "__import__('authlib.jose')\n",
        "import importlib; importlib.import_module('authlib.jose')\n",
        "from importlib import import_module as load; load('authlib.jose')\n",
    ],
)
def test_static_command_rejects_a_legacy_import(tmp_path: Path, code: str) -> None:
    source = tmp_path / "adapter.py"
    source.write_text(code, encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "tools/check_imports.py", str(source)],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 1
    assert "prohibited legacy JOSE import" in result.stdout


def test_static_command_accepts_joserfc_and_nonexecuted_fixture_text(tmp_path: Path) -> None:
    source = tmp_path / "adapter.py"
    source.write_text(
        "from joserfc import jwt\n"
        "from authlib.oauth2.rfc7523 import PrivateKeyJWT\n"
        "example = 'import authlib.jose'\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, "tools/check_imports.py", str(source)],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stdout


@pytest.mark.parametrize("code", ["def invalid(\n", "#" * (1024 * 1024 + 1)])
def test_static_command_fails_closed_for_uninspectable_source(tmp_path: Path, code: str) -> None:
    source = tmp_path / "adapter.py"
    source.write_text(code, encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "tools/check_imports.py", str(source)],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 1
    assert "cannot inspect source safely" in result.stdout


def test_deferred_service_commands_are_unavailable() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "mycelial", "serve"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 2
    assert "unrecognized arguments: serve" in result.stderr
