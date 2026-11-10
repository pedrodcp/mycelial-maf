#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/planning"
export DOCKER_CONTEXT=default
export MYCELIAL_SERVICE_IMAGE=mycelial-planning-compat:local
case "$1" in
  planning)
    export MYCELIAL_PLANNING_INTEGRATION=1
    tests=(tests/integration/test_planning_postgres.py tests/integration/test_planning_work.py)
    ;;
  regression)
    export MYCELIAL_GOAL_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1 MYCELIAL_WORK_INTEGRATION=1
    tests=(tests/integration/test_goals_postgres.py
      tests/integration/test_policy_postgres.py::test_guard_and_revocation_serialize_and_new_decisions_remain_denied
      tests/integration/test_policy_postgres.py::test_method_and_handler_activation_pin_exact_identity_without_executing_code
      tests/integration/test_policy_postgres.py::test_authoritative_registry_and_unavailable_checks_fail_closed
      'tests/integration/test_work_postgres.py::test_requester_separates_own_work_permission_and_restores_same_acceptance[False-allow-60]'
      'tests/integration/test_work_postgres.py::test_requester_separates_own_work_permission_and_restores_same_acceptance[False-require_approval-60]')
    ;;
  *) exit 2 ;;
esac
mkdir -p build .runtime
export MYCELIAL_RESULTS_NAME="21-$1.xml"
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/$1-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/19/run-pytest.py "$@" -x --tb=short --no-showlocals --junitxml="build/$MYCELIAL_RESULTS_NAME"
' mycelial-local-qualification "${tests[@]}"
