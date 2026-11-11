#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/knowledge"
mkdir -p build .runtime
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline > build/26-install.log 2>&1
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-artifacts-compat:local")' > build/26-image.log 2>&1
PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=build/26-linux-quality.xml' .venv/bin/python tools/check.py > build/26-linux-quality.log 2>&1
.venv/bin/python -m uv build --no-build-isolation > build/26-linux-build.log 2>&1
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py > build/26-linux-manifest.json
sha256sum dist/*.whl > build/26-linux-wheel.sha256
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-artifacts-compat:local
export MYCELIAL_ARTIFACT_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1 MYCELIAL_DISCLOSURE_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/artifacts-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_artifacts_postgres.py tests/integration/test_disclosure_broker_postgres.py tests/integration/test_disclosure_postgres.py tests/integration/test_policy_postgres.py -v -x --tb=short --no-showlocals --junitxml=build/26-components.xml
' > build/26-components.log 2>&1
