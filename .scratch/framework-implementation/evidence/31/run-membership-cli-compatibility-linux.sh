#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_DIRECTORY_INTEGRATION=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/membership-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
  .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
  .venv/bin/python -m pytest \
    tests/integration/test_network_directory.py::test_native_cli_admission_pagination_and_runtime_grants \
    -v --tb=short --no-showlocals \
    --junitxml=/tmp/31-membership-cli-compatibility.xml
' > /tmp/31-membership-cli-compatibility.log 2>&1
