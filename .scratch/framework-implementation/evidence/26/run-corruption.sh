#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/knowledge"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-artifacts-compat:local
export MYCELIAL_ARTIFACT_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1 MYCELIAL_DISCLOSURE_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/artifact-corruption-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_artifacts_postgres.py::test_complete_file_disclosure_is_verified_and_never_replays -v -x --tb=short --no-showlocals --junitxml=build/26-corruption.xml
' > build/26-corruption.log 2>&1
