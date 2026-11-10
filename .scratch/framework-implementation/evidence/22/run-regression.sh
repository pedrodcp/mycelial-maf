#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/reassessment"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-reassessment-compat:local
export MYCELIAL_REASSESSMENT_INTEGRATION=1 MYCELIAL_PLANNING_INTEGRATION=1
export MYCELIAL_GOAL_INTEGRATION=1 MYCELIAL_DELIVERY_INTEGRATION=1
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/reassessment-credentials.XXXXXX")
export XDG_DATA_HOME PYTHONUNBUFFERED=1
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_reassessment_peer.py tests/integration/test_planning_work.py tests/integration/test_planning_postgres.py tests/integration/test_goals_postgres.py tests/integration/test_delivery_postgres.py -v -x --tb=short --no-showlocals --junitxml=build/22-regression.xml
'
