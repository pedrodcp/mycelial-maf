#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACTION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_action_postgres.py::test_concurrent_publication_retries_after_terminal_loss_and_parameter_expiry \
  tests/integration/test_recovery_action_postgres.py::test_action_claim_is_independently_durable_before_destination_effect \
  tests/integration/test_recovery_action_postgres.py::test_legacy_broker_cannot_claim_after_concurrent_source_enrollment \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-action-characterization.xml \
  > /tmp/31-action-characterization.log 2>&1
