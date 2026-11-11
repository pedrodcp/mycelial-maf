#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/outcomes"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-outcomes-compat:local
export MYCELIAL_OUTCOMES_INTEGRATION=1 PYTHONUNBUFFERED=1
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/outcomes-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_goal_controls_work.py -k "not outage and not lost_acceptance and not explicit_cancel" -v -x --tb=short --no-showlocals --junitxml=build/23-work-final.xml
'
