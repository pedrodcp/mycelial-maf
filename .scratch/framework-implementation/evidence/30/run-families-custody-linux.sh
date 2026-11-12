#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_CONFIGURATION_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_CREATION_INTEGRATION=1 MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION=1 MYCELIAL_AUTHORITY_INTEGRATION=1
export PYTHONUNBUFFERED=1 MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_control_backup_export_postgres.py::test_owner_capability_configuration_is_included_with_its_original_bound tests/integration/test_control_backup_export_postgres.py::test_control_families_preserve_safety_state_without_private_json_values tests/integration/test_configuration_retention_postgres.py::test_owner_configuration_preview_and_maintenance_share_one_bounded_cleanup_budget tests/integration/test_configuration_claims_postgres.py tests/integration/test_backup_creation_postgres.py::test_creation_denies_symlink_in_backup_storage_without_following_or_publishing -v -s --tb=short --no-showlocals --junitxml=/tmp/30-claims-maintenance-green-families-custody-red.xml
' > /tmp/30-claims-maintenance-green-families-custody-red.log 2>&1
