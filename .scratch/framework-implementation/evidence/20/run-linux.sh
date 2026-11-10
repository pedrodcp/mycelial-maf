#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/decisions"
export DOCKER_CONTEXT=default
export MYCELIAL_SERVICE_IMAGE=mycelial-decisions-compat:local
case "$1" in
  decisions)
    export MYCELIAL_DECISION_INTEGRATION=1
    export MYCELIAL_ROOTLESS_SOCKET="/run/user/$(id -u)/docker.sock"
    MYCELIAL_LAUNCHER_IMAGE=$(docker --host "unix://$MYCELIAL_ROOTLESS_SOCKET" image inspect mycelial-restricted-compat:local --format '{{.Id}}')
    export MYCELIAL_LAUNCHER_IMAGE
    tests=(tests/integration/test_decisions_postgres.py)
    ;;
  workers)
    export MYCELIAL_WORKER_INTEGRATION=1
    tests=(tests/integration/test_workers_postgres.py -k 'runtime_loss or worker_action or (activated_worker and echo)')
    ;;
  policy)
    export MYCELIAL_POLICY_INTEGRATION=1
    tests=(tests/integration/test_policy_postgres.py -k 'unavailable_checks or guard_and_revocation or handler_activation')
    ;;
  restricted)
    export MYCELIAL_RESTRICTED_INTEGRATION=1
    export MYCELIAL_ROOTLESS_SOCKET="/run/user/$(id -u)/docker.sock"
    MYCELIAL_LAUNCHER_IMAGE=$(docker --host "unix://$MYCELIAL_ROOTLESS_SOCKET" image inspect mycelial-restricted-compat:local --format '{{.Id}}')
    export MYCELIAL_LAUNCHER_IMAGE
    tests=(tests/integration/test_restricted_workers.py)
    ;;
  *) exit 2 ;;
esac
mkdir -p build .runtime
export MYCELIAL_RESULTS_NAME="20-$1.xml"
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/$1-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/19/run-pytest.py "$@" -x --tb=short --no-showlocals --junitxml="build/$MYCELIAL_RESULTS_NAME"
' mycelial-local-qualification "${tests[@]}"
