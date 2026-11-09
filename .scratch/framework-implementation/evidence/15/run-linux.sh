#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/restricted"
export DOCKER_CONTEXT=default
export MYCELIAL_SERVICE_IMAGE=mycelial-restricted-service:local
export MYCELIAL_ROOTLESS_SOCKET="/run/user/$(id -u)/docker.sock"
MYCELIAL_LAUNCHER_IMAGE=$(docker --host "unix://$MYCELIAL_ROOTLESS_SOCKET" image inspect mycelial-restricted-compat:local --format '{{.Id}}')
export MYCELIAL_LAUNCHER_IMAGE
case "$1" in
 restricted) export MYCELIAL_RESTRICTED_INTEGRATION=1; tests=(tests/integration/test_restricted_workers.py) ;;
 public) export MYCELIAL_RESTRICTED_INTEGRATION=1; tests=(tests/integration/test_restricted_workers_postgres.py) ;;
 workers) export MYCELIAL_WORKER_INTEGRATION=1; tests=(tests/integration/test_workers_postgres.py) ;;
 services) export MYCELIAL_SERVICE_INTEGRATION=1 MYCELIAL_DIRECTORY_INTEGRATION=1; tests=(tests/integration/test_services_postgres.py tests/integration/test_network_directory.py) ;;
 *) exit 2 ;;
esac
export MYCELIAL_RESULTS_NAME="$1-results.xml"
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/$1-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python -m pytest "$@" --tb=short --no-showlocals --junitxml="build/$MYCELIAL_RESULTS_NAME"
' mycelial-local-qualification "${tests[@]}"
