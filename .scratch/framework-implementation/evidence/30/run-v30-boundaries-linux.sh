#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BACKUP_EXPORT_INTEGRATION=1 MYCELIAL_CONFIGURATION_INTEGRATION=1 MYCELIAL_POLICY_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_CREATION_INTEGRATION=1 MYCELIAL_CONFIGURATION_CLAIMS_INTEGRATION=1 MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_BACKUP_CONFIGURATION_INTEGRATION=1 MYCELIAL_BACKUP_JOB_INTEGRATION=1 MYCELIAL_NETWORK_CONFIGURATION_RECEIVER_INTEGRATION=1
export PYTHONUNBUFFERED=1 MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_control_backup_export_postgres.py::test_event_source_configuration_export_requires_original_bound_and_excludes_legacy_schema tests/integration/test_control_backup_export_postgres.py::test_publication_observes_unconfigured_profile_between_fresh_metadata_statements tests/integration/test_configuration_claims_postgres.py::test_retention_metadata_survives_owner_shortening_and_body_cleanup_without_copy_permission tests/integration/test_configuration_claims_postgres.py::test_network_claim_sdk_uses_real_network_service_oidc_and_rejects_substitution tests/integration/test_backup_creation_postgres.py::test_failed_creation_preserves_foreign_object_that_won_temporary_name_collision tests/integration/test_network_configuration_receiver.py tests/integration/test_backup_jobs_cli.py -v -s --tb=short --no-showlocals --junitxml=/tmp/30-v30-integration-green-new-boundaries-red.xml
' > /tmp/30-v30-integration-green-new-boundaries-red.log 2>&1
