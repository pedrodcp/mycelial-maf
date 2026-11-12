#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_CONFIGURATION_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_control_backup_export_postgres.py::test_configuration_export_tracks_operator_shortening_without_resetting_original_clock tests/integration/test_configuration_retention_postgres.py::test_expired_configuration_cleanup_removes_only_body_and_preserves_authority_markers -v -s --tb=short --no-showlocals --junitxml=/tmp/30-exporter-policy-and-cleanup-red.xml
' > /tmp/30-exporter-policy-and-cleanup-red.log 2>&1
