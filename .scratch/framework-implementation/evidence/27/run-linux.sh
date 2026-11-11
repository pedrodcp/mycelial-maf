#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/knowledge"
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline > build/27-install.log 2>&1
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-validation-compat:local")' > build/27-image.log 2>&1
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-validation-compat:local
export MYCELIAL_VALIDATION_INTEGRATION=1 MYCELIAL_DECISION_INTEGRATION=1
export MYCELIAL_ROOTLESS_SOCKET="/run/user/$(id -u)/docker.sock"
.venv/bin/python -c 'from pathlib import Path; import os; from tools.restricted_image import prepare_image; print(prepare_image(Path(os.environ["MYCELIAL_ROOTLESS_SOCKET"])))' > build/27-restricted-image.log 2>&1
MYCELIAL_LAUNCHER_IMAGE=$(docker --host "unix://$MYCELIAL_ROOTLESS_SOCKET" image inspect mycelial-restricted-compat:local --format '{{.Id}}')
export MYCELIAL_LAUNCHER_IMAGE
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/validation-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_validation_postgres.py tests/integration/test_decisions_postgres.py -v -x --tb=short --no-showlocals --junitxml=build/27-components.xml
' > build/27-components.log 2>&1
