#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_MEMBERSHIP_INTEGRATION=1
export MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE=mycelial-receipt-baseline-b9ac054:local
.venv/bin/python -m pytest \
  tests/integration/test_recovery_membership_postgres.py \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-membership-history-characterization.xml \
  > /tmp/31-membership-history-characterization.log 2>&1
