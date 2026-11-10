#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/delegation"
export DOCKER_CONTEXT=default
export MYCELIAL_SERVICE_IMAGE=mycelial-delegation-compat:local
case "$1" in
 goal-regressions) export MYCELIAL_GOAL_INTEGRATION=1; tests=(tests/integration/test_goals_postgres.py -k 'retained_parent_observation or budget_increase_preserves or claimed_uncertainty') ;;
 delegation-owner) export MYCELIAL_DELEGATION_INTEGRATION=1; tests=(tests/integration/test_delegation_postgres.py -k "delegated_disclosure and owner") ;;
 delegation-flow) export MYCELIAL_DELEGATION_INTEGRATION=1; tests=(tests/integration/test_delegation_postgres.py -k delegated_disclosure) ;;
 delegation) export MYCELIAL_DELEGATION_INTEGRATION=1; tests=(tests/integration/test_delegation_postgres.py) ;;
 recovery-rootless) export MYCELIAL_RESTRICTED_INTEGRATION=1; export MYCELIAL_ROOTLESS_SOCKET="/run/user/$(id -u)/docker.sock"; MYCELIAL_LAUNCHER_IMAGE=$(docker --host "unix://$MYCELIAL_ROOTLESS_SOCKET" image inspect mycelial-restricted-compat:local --format '{{.Id}}'); export MYCELIAL_LAUNCHER_IMAGE; tests=(tests/integration/test_restricted_workers.py -k 'checkpoint_frame or close_before_launch or deadline_stops') ;;
 recovery) export MYCELIAL_RECOVERY_INTEGRATION=1; tests=(tests/integration/test_recovery_postgres.py) ;;
 corrected) export MYCELIAL_CANCELLATION_INTEGRATION=1; tests=(tests/integration/test_cancellation_postgres.py -k 'owner_pending or fences_queued') ;;
 cancellation) export MYCELIAL_CANCELLATION_INTEGRATION=1; tests=(tests/integration/test_cancellation_postgres.py) ;;
 stops) export MYCELIAL_RESTRICTED_INTEGRATION=1; export MYCELIAL_ROOTLESS_SOCKET="/run/user/$(id -u)/docker.sock"; MYCELIAL_LAUNCHER_IMAGE=$(docker --host "unix://$MYCELIAL_ROOTLESS_SOCKET" image inspect mycelial-restricted-compat:local --format '{{.Id}}'); export MYCELIAL_LAUNCHER_IMAGE; tests=(tests/integration/test_restricted_workers.py -k 'deadline_stops or stopping_fences or requested_stop or broker_action_is_blocked or close_before_launch') ;;
 scheduling) export MYCELIAL_SCHEDULING_INTEGRATION=1; tests=(tests/integration/test_scheduling_postgres.py) ;;
 workers) export MYCELIAL_WORKER_INTEGRATION=1; tests=(tests/integration/test_workers_postgres.py -k 'runtime_loss or worker_action or (activated_worker and echo)') ;;
 work) export MYCELIAL_WORK_INTEGRATION=1; tests=(tests/integration/test_work_postgres.py -k 'concurrent_admission_counts_input_waits or input_has_separate or explicit_decline_seeks_next_exact_provider') ;;
 goals) export MYCELIAL_GOAL_INTEGRATION=1; tests=(tests/integration/test_goals_postgres.py -k claimed_uncertainty_holds_outstanding) ;;
 restricted)
   export MYCELIAL_RESTRICTED_INTEGRATION=1
   export MYCELIAL_ROOTLESS_SOCKET="/run/user/$(id -u)/docker.sock"
   MYCELIAL_LAUNCHER_IMAGE=$(docker --host "unix://$MYCELIAL_ROOTLESS_SOCKET" image inspect mycelial-restricted-compat:local --format '{{.Id}}')
   export MYCELIAL_LAUNCHER_IMAGE
   tests=(tests/integration/test_restricted_workers_postgres.py)
   ;;
 busy) export MYCELIAL_SCHEDULING_INTEGRATION=1; tests=(tests/integration/test_scheduling_postgres.py -k busy_workers) ;;
 *) exit 2 ;;
esac
export MYCELIAL_RESULTS_NAME="$1-results.xml"
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/$1-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/19/run-pytest.py "$@" -x --tb=short --no-showlocals --junitxml="build/$MYCELIAL_RESULTS_NAME"
' mycelial-local-qualification "${tests[@]}"
