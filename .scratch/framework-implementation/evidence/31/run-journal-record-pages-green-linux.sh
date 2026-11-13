#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1 PYTHONUNBUFFERED=1
.venv/bin/python -m pytest tests/integration/test_recovery_journal_records.py::test_reader_resumes_bounded_signed_record_pages_after_custodian_restart -v -s --tb=short --no-showlocals --junitxml=/tmp/31-journal-record-pages-green.xml > /tmp/31-journal-record-pages-green.log 2>&1
