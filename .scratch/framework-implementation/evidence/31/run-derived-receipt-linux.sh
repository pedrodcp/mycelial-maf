#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_COLLECTION_INTEGRATION=1
export MYCELIAL_RECOVERY_DERIVED_COLLECTION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_collection_postgres.py \
  tests/integration/test_recovery_derived_collection_postgres.py \
  -v --tb=short --no-showlocals --junitxml=/tmp/31-derived-receipt-green.xml \
  > /tmp/31-derived-receipt-green.log 2>&1
