#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_CONFIGURATION_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_CREATION_INTEGRATION=1 MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION=1 MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_BACKUP_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_JOB_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_RECEIVER_INTEGRATION=1 MYCELIAL_NETWORK_RETENTION_INTEGRATION=1 MYCELIAL_DIRECTORY_INTEGRATION=1 MYCELIAL_NETWORK_BACKUP_EXPORT_INTEGRATION=1
export PYTHONUNBUFFERED=1 MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_network_backup_export_postgres.py::test_network_export_obtains_fresh_backup_claim_before_copying_known_capability tests/integration/test_backup_storage_postgres.py::test_rotation_io_failure_preserves_new_verified_copy_and_reports_failed_job tests/integration/test_backup_storage_postgres.py::test_backup_job_rotates_around_creation_and_keeps_room_for_next_export tests/integration/test_configuration_retention_postgres.py::test_unconfigured_policy_does_not_postpone_known_definition_cleanup tests/integration/test_backup_configuration_verification_postgres.py::test_configuration_backup_verification_obeys_current_operator_shortening tests/integration/test_network_directory.py::test_native_cli_admission_pagination_and_runtime_grants tests/integration/test_network_directory.py::test_publication_quota_is_per_authenticated_publisher -v -s --tb=short --no-showlocals --junitxml=/tmp/30-archive-fault-directory-green-unset-policy-red.xml
' > /tmp/30-archive-fault-directory-green-unset-policy-red.log 2>&1
