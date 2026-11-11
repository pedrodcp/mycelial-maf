#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/outcomes"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-outcomes-compat:local
export MYCELIAL_REASSESSMENT_INTEGRATION=1 MYCELIAL_PLANNING_INTEGRATION=1
export MYCELIAL_GOAL_INTEGRATION=1 MYCELIAL_WORKER_INTEGRATION=1 MYCELIAL_CANCELLATION_INTEGRATION=1 MYCELIAL_DELEGATION_INTEGRATION=1
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/outcomes-regression-credentials.XXXXXX")
export XDG_DATA_HOME PYTHONUNBUFFERED=1
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_reassessment_postgres.py tests/integration/test_reassessment_peer.py tests/integration/test_planning_work.py tests/integration/test_planning_postgres.py tests/integration/test_goals_postgres.py tests/integration/test_workers_postgres.py tests/integration/test_cancellation_postgres.py tests/integration/test_delegation_postgres.py::test_withdrawal_fences_a_delayed_original_request_across_restart tests/integration/test_delegation_postgres.py::test_withdrawal_preserves_accepted_work_until_explicit_task_cancellation -v -x --tb=short --no-showlocals --junitxml=build/23-regression.xml
'
