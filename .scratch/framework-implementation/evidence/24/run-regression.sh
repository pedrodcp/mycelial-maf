#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/outcomes"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-outcomes-compat:local
export MYCELIAL_OUTCOMES_INTEGRATION=1 MYCELIAL_PLANNING_INTEGRATION=1 MYCELIAL_REASSESSMENT_INTEGRATION=1 MYCELIAL_GOAL_INTEGRATION=1
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/standing-regression-credentials.XXXXXX")
export XDG_DATA_HOME PYTHONUNBUFFERED=1
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_goal_outcomes_postgres.py tests/integration/test_planning_postgres.py tests/integration/test_reassessment_postgres.py tests/integration/test_goals_postgres.py -v -x --tb=short --no-showlocals --junitxml=build/24-regression.xml
' > build/24-regression.log 2>&1
