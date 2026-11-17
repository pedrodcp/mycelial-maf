#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1
.venv/bin/python -m pytest tests/integration/test_recovery_allocation_observation_postgres.py \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-allocation-observation-green.xml \
  > /tmp/31-allocation-observation-green.log 2>&1
