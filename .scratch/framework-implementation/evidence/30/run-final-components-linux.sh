#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_CONFIGURATION_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_CREATION_INTEGRATION=1 MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION=1 MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_BACKUP_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_JOB_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_RECEIVER_INTEGRATION=1 MYCELIAL_NETWORK_RETENTION_INTEGRATION=1 MYCELIAL_DIRECTORY_INTEGRATION=1 MYCELIAL_NETWORK_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_WORK_INTEGRATION=1 MYCELIAL_WORKER_INTEGRATION=1 MYCELIAL_DELEGATION_INTEGRATION=1
export PYTHONUNBUFFERED=1 MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_backup_configuration_verification_postgres.py tests/integration/test_backup_creation_postgres.py tests/integration/test_backup_storage_postgres.py tests/integration/test_backup_jobs_cli.py tests/integration/test_control_backup_export_postgres.py tests/integration/test_network_backup_export_postgres.py tests/integration/test_configuration_claims_postgres.py tests/integration/test_configuration_backup_identity_postgres.py tests/integration/test_configuration_retention_postgres.py tests/integration/test_network_configuration_provenance.py tests/integration/test_network_configuration_receiver.py tests/integration/test_network_configuration_sql.py tests/integration/test_network_retention_postgres.py tests/integration/test_network_directory.py tests/integration/test_work_postgres.py::test_discovered_exact_contract_acceptance_is_durable_and_waits_without_input tests/integration/test_work_postgres.py::test_explicit_decline_seeks_next_exact_provider_with_durable_operation_bound tests/integration/test_delegation_postgres.py::test_delegated_disclosure_restart_and_stop_propagation_keep_unknown_children_reserved[owner-work_environment0] -v -s --tb=short --no-showlocals --junitxml=/tmp/30-linux-final-components.xml
' > /tmp/30-linux-final-components.log 2>&1
