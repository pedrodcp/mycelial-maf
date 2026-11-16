#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACCEPTED_RECONCILIATION_INTEGRATION=1
export MYCELIAL_RECOVERY_RECONCILIATION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_accepted_reconciliation_postgres.py \
  tests/integration/test_recovery_allocation_reconciliation_postgres.py \
  -v --tb=short --no-showlocals --junitxml=/tmp/31-accepted-reconciliation-characterization.xml \
  > /tmp/31-accepted-reconciliation-characterization.log 2>&1
