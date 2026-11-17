#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_FILE_REMOVAL_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_file_removal_postgres.py \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-file-removal-green.xml \
  > /tmp/31-file-removal-green.log 2>&1
