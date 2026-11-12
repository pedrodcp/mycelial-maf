#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_CONFIGURATION_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_CREATION_INTEGRATION=1 MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION=1 MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_BACKUP_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_JOB_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_RECEIVER_INTEGRATION=1 MYCELIAL_NETWORK_RETENTION_INTEGRATION=1 MYCELIAL_DIRECTORY_INTEGRATION=1
export PYTHONUNBUFFERED=1 MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_network_directory.py::test_administrator_admission_and_exact_published_contracts tests/integration/test_backup_storage_postgres.py::test_operator_rotates_authenticated_older_copy_preserving_latest_and_opaque_pool_bytes tests/integration/test_configuration_backup_identity_postgres.py::test_owner_backup_approval_is_single_use_for_one_exact_oidc_copy_action tests/integration/test_network_retention_postgres.py::test_pre31_legacy_capability_upgrade_never_invents_copy_provenance -v -s --tb=short --no-showlocals --junitxml=/tmp/30-directory-rotation-red-approval-legacy.xml
' > /tmp/30-directory-rotation-red-approval-legacy.log 2>&1
