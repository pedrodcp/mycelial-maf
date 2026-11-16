#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_PROVIDER_ACCEPTANCE_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_provider_acceptance_postgres.py \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-provider-acceptance-boundaries.xml \
  > /tmp/31-provider-acceptance-boundaries.log 2>&1

export MYCELIAL_WORK_INTEGRATION=1
export MYCELIAL_RECOVERY_ACCEPTED_RECONCILIATION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_work_postgres.py::test_discovered_exact_contract_acceptance_is_durable_and_waits_without_input \
  tests/integration/test_work_postgres.py::test_input_has_separate_disclosure_and_deadline_without_resetting_accepted_work \
  tests/integration/test_work_postgres.py::test_receiving_owner_approval_reserves_pending_until_exact_single_grant \
  tests/integration/test_work_postgres.py::test_lost_delivery_reply_and_provider_restart_preserve_one_accepted_task \
  'tests/integration/test_recovery_accepted_reconciliation_postgres.py::test_live_acceptance_is_independently_retained_without_releasing_held_work[retry-work_environment0]' \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-provider-acceptance-compatibility.xml \
  > /tmp/31-provider-acceptance-compatibility.log 2>&1

.venv/bin/python -m pytest \
  'tests/integration/test_recovery_provider_acceptance_postgres.py::test_provider_acceptance_retains_original_task_before_acknowledgement[work_environment0]' \
  'tests/integration/test_recovery_provider_acceptance_postgres.py::test_source_exit_recovers_first_task_without_reaccepting_or_refunding[after_intent-work_environment0]' \
  'tests/integration/test_recovery_provider_acceptance_postgres.py::test_pending_acceptance_preserves_authority_checks_and_publication_barriers[pause_after_intent-work_environment0]' \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-provider-acceptance-warm-final.xml \
  > /tmp/31-provider-acceptance-warm-final.log 2>&1

export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
.venv/bin/python -m pytest \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -v -s --tb=short --no-showlocals --junitxml=/tmp/31-provider-acceptance-disk-loss.xml \
  > /tmp/31-provider-acceptance-disk-loss.log 2>&1
