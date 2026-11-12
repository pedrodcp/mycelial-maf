#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_CONFIGURATION_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_CREATION_INTEGRATION=1 MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION=1 MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_BACKUP_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_JOB_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_RECEIVER_INTEGRATION=1 MYCELIAL_NETWORK_RETENTION_INTEGRATION=1 MYCELIAL_NETWORK_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_NETWORK_INTEGRATION=1
export PYTHONUNBUFFERED=1 MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_network_configuration_sql.py tests/integration/test_backup_storage_postgres.py::test_shared_pool_counts_opaque_bytes_and_preserves_latest_authenticated_backup tests/integration/test_network_retention_postgres.py::test_network_maintenance_preserves_copy_clocks_and_shares_one_cleanup_budget tests/integration/test_backup_jobs_cli.py::test_host_backup_round_runs_registered_profiles_through_installed_cli tests/integration/test_configuration_backup_identity_postgres.py::test_owner_backup_approval_is_single_use_for_one_exact_oidc_copy_action tests/integration/test_network_backup_export_postgres.py::test_network_export_obtains_fresh_backup_claim_before_copying_known_capability tests/integration/test_network_directory.py::test_administrator_admission_and_exact_published_contracts tests/integration/test_control_backup_export_postgres.py::test_network_metadata_export_preserves_identity_pins_without_copying_capability_body tests/integration/test_network_configuration_receiver.py::test_registered_owner_configuration_is_published_through_distinct_network_identity -v -s --tb=short --no-showlocals --junitxml=/tmp/30-boundaries-green-backup-directory-red.xml
' > /tmp/30-boundaries-green-backup-directory-red.log 2>&1
