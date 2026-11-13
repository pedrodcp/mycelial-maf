#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_REVOCATION_INTEGRATION=1 PYTHONUNBUFFERED=1
.venv/bin/python -m pytest tests/integration/test_recovery_revocation_postgres.py::test_operator_revocation_requires_scoped_independent_custody_and_keeps_exact_retry -v -s --tb=short --no-showlocals --junitxml=/tmp/31-operator-revocation-red.xml > /tmp/31-operator-revocation-red.log 2>&1
