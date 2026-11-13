#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1 PYTHONUNBUFFERED=1
.venv/bin/python -m pytest tests/integration/test_recovery_journal_custody.py::test_live_registry_revokes_exact_producer_without_losing_pending_obligations -v -s --tb=short --no-showlocals --junitxml=/tmp/31-journal-live-registry-green.xml > /tmp/31-journal-live-registry-green.log 2>&1
