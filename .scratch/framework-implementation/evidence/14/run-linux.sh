#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/workers"
unset PYTHONPATH PYTEST_PLUGINS
unset MYCELIAL_WORKER_INTEGRATION MYCELIAL_WORK_INTEGRATION MYCELIAL_DISCLOSURE_INTEGRATION MYCELIAL_GOAL_INTEGRATION MYCELIAL_APPROVAL_INTEGRATION MYCELIAL_BROKER_INTEGRATION MYCELIAL_POLICY_INTEGRATION MYCELIAL_SERVICE_INTEGRATION MYCELIAL_DIRECTORY_INTEGRATION MYCELIAL_DELIVERY_INTEGRATION MYCELIAL_AUTHORITY_INTEGRATION MYCELIAL_IDENTITY_INTEGRATION MYCELIAL_NATIVE_CREDENTIALS_INTEGRATION
export MYCELIAL_SERVICE_IMAGE=mycelial-workers-compat:local
case "$1" in
 workers) tests=(tests/integration/test_workers_postgres.py); export MYCELIAL_WORKER_INTEGRATION=1 ;;
 work) tests=(tests/test_work.py tests/integration/test_work_postgres.py); export MYCELIAL_WORK_INTEGRATION=1 ;;
 disclosures) tests=(tests/test_disclosure.py tests/integration/test_disclosure_postgres.py tests/integration/test_disclosure_broker_postgres.py); export MYCELIAL_DISCLOSURE_INTEGRATION=1 ;;
 goals) tests=(tests/test_goals.py tests/integration/test_goals_postgres.py); export MYCELIAL_GOAL_INTEGRATION=1 ;;
 approvals) tests=(tests/test_approvals.py tests/integration/test_approvals_postgres.py); export MYCELIAL_APPROVAL_INTEGRATION=1 ;;
 broker) tests=(tests/test_broker.py tests/integration/test_broker_postgres.py); export MYCELIAL_BROKER_INTEGRATION=1 ;;
 policy) tests=(tests/integration/test_policy_postgres.py); export MYCELIAL_POLICY_INTEGRATION=1 ;;
 authority) tests=(tests/integration/test_live_authority.py); export MYCELIAL_AUTHORITY_INTEGRATION=1 ;;
 delivery) tests=(tests/integration/test_delivery_postgres.py); export MYCELIAL_DELIVERY_INTEGRATION=1 ;;
 services) tests=(tests/integration/test_services_postgres.py tests/integration/test_network_directory.py); export MYCELIAL_SERVICE_INTEGRATION=1 MYCELIAL_DIRECTORY_INTEGRATION=1 ;;
 identity) tests=(tests/integration); export MYCELIAL_IDENTITY_INTEGRATION=1 MYCELIAL_NATIVE_CREDENTIALS_INTEGRATION=1 ;;
 *) exit 2 ;;
esac
export MYCELIAL_RESULTS_NAME="$1-results.xml" XDG_DATA_HOME
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/$1-credentials.XXXXXX")
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python -m pytest "$@" --tb=short --no-showlocals --junitxml="build/$MYCELIAL_RESULTS_NAME"
' mycelial-local-qualification "${tests[@]}"
