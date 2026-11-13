#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1 MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2 PYTHONUNBUFFERED=1
.venv/bin/python -m pytest tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage -v -s --tb=short --no-showlocals --junitxml=/tmp/31-disk-loss-complete.xml > /tmp/31-disk-loss-complete.log 2>&1
