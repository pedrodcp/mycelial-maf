#!/bin/bash
# Run the named local compatibility cohort without enabling unrelated integrations.
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/ticket55"
for variable in ${!MYCELIAL_@}; do
    unset "$variable"
done
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket55-compat:local
export MYCELIAL_FIXTURE_DATABASE_MIB=512
mode=${1:?choose artifact, received, workers, unit or quality}
output=/tmp/mycelial-ticket55-evidence
mkdir -p "$output"
case "$mode" in
    artifact)
        export MYCELIAL_WORKER_INTEGRATION=1
        tests=(tests/integration/test_worker_artifact_input_postgres.py)
        ;;
    received)
        export MYCELIAL_RECEIVED_INTEGRATION=1
        tests=(tests/integration/test_received_artifacts_postgres.py)
        ;;
    workers)
        export MYCELIAL_WORKER_INTEGRATION=1
        tests=(tests/integration/test_workers_postgres.py)
        ;;
    unit)
        tests=(tests/test_worker_artifact_input.py tests/test_workers.py)
        ;;
    quality)
        export PYTEST_ADDOPTS="--tb=short --no-showlocals --junitxml=$output/quality.xml"
        exec .venv/bin/python tools/check.py > "$output/quality.log" 2>&1
        ;;
    *) exit 2 ;;
esac
exec .venv/bin/python -m pytest "${tests[@]}" --tb=short --no-showlocals \
    -o faulthandler_timeout=240 --junitxml="$output/$mode.xml" > "$output/$mode.log" 2>&1
