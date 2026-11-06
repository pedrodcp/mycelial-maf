"""Exercise the process-wide import boundary through fresh SDK/CLI processes."""

from __future__ import annotations

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

pytestmark = pytest.mark.acceptance("A81", "A85")


def run_python(*arguments: str, timeout: int = 10) -> subprocess.CompletedProcess[str]:
    """Run a trusted synthetic probe in a bounded, fresh interpreter process."""
    return subprocess.run(
        [sys.executable, *arguments],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def test_sdk_denies_legacy_jose_import() -> None:
    result = run_python("-c", "import mycelial; import authlib.jose")
    assert result.returncode != 0
    assert "Legacy JOSE is prohibited" in result.stderr


def test_cli_reports_installed_version() -> None:
    result = run_python("-m", "mycelial", "--version")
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
    result = run_python("-c", source)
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
    result = run_python("-c", source, timeout=15)
    assert result.returncode == 0, result.stderr


def test_guard_survives_concurrent_fresh_processes_and_restart() -> None:
    source = "import mycelial; from importlib import import_module; import_module('authlib.jose')"

    def attempt(_: int) -> subprocess.CompletedProcess[str]:
        return run_python("-c", source)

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
        "import importlib; importlib.import_module('.jose', 'authlib')\n",
        "from importlib import import_module as load; load('.jose', package='authlib')\n",
    ],
)
def test_static_command_rejects_a_legacy_import(tmp_path: Path, code: str) -> None:
    source = tmp_path / "adapter.py"
    source.write_text(code, encoding="utf-8")
    result = run_python("tools/check_imports.py", str(source))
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
    result = run_python("tools/check_imports.py", str(source))
    assert result.returncode == 0, result.stdout


@pytest.mark.parametrize("code", ["def invalid(\n", "#" * (1024 * 1024 + 1)])
def test_static_command_fails_closed_for_uninspectable_source(tmp_path: Path, code: str) -> None:
    source = tmp_path / "adapter.py"
    source.write_text(code, encoding="utf-8")
    result = run_python("tools/check_imports.py", str(source))
    assert result.returncode == 1
    assert "cannot inspect source safely" in result.stdout


def test_deferred_service_commands_are_unavailable() -> None:
    result = run_python("-m", "mycelial", "serve")
    assert result.returncode == 2
    assert "serve" in result.stderr
    assert "error:" in result.stderr


def test_static_command_rejects_symlinked_source_directories(tmp_path: Path) -> None:
    hidden = tmp_path / "hidden"
    hidden.mkdir()
    (hidden / "adapter.py").write_text("import authlib.jose\n", encoding="utf-8")
    source = tmp_path / "source"
    source.mkdir()
    (source / "linked").symlink_to(hidden, target_is_directory=True)
    result = run_python("tools/check_imports.py", str(source))
    assert result.returncode == 1
    assert "cannot inspect source safely" in result.stdout


def test_sdk_startup_rejects_a_concurrent_inflight_legacy_import() -> None:
    # A loader pauses before sys.modules publication, at the import-system boundary.
    # The framework must wait for that in-flight import before declaring startup safe.
    source = """
import importlib.abc
import importlib.util
import sys
import threading

creating = threading.Event()
release = threading.Event()
sdk_done = threading.Event()
sdk_result = []

class PausedLoader(importlib.abc.Loader):
    def create_module(self, spec):
        creating.set()
        assert release.wait(5)
        return None
    def exec_module(self, module):
        pass

class FixtureFinder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'authlib.jose':
            return importlib.util.spec_from_loader(fullname, PausedLoader(), is_package=True)
        return None

sys.meta_path.insert(0, FixtureFinder())
def import_legacy():
    import authlib.jose

def import_sdk():
    try:
        import mycelial
        sdk_result.append('allowed')
    except ImportError:
        sdk_result.append('denied')
    finally:
        sdk_done.set()

legacy = threading.Thread(target=import_legacy)
legacy.start()
assert creating.wait(5)
sdk = threading.Thread(target=import_sdk)
sdk.start()
sdk_done.wait(0.5)
release.set()
legacy.join(5)
sdk.join(5)
assert not legacy.is_alive() and not sdk.is_alive()
assert sdk_result == ['denied'], sdk_result
"""
    result = run_python("-c", source, timeout=15)
    assert result.returncode == 0, result.stderr
