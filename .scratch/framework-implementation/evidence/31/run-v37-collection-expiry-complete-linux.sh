#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_DELETION_INTEGRATION=1 MYCELIAL_RECOVERY_COLLECTION_INTEGRATION=1 MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1
.venv/bin/python -m pytest tests/integration/test_recovery_deletion_postgres.py tests/integration/test_recovery_collection_postgres.py \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-v37-collection-expiry-complete.xml \
  > /tmp/31-v37-collection-expiry-complete.log 2>&1
