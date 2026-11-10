#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/reassessment"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-reassessment-compat:local
export MYCELIAL_DELIVERY_INTEGRATION=1 PYTHONUNBUFFERED=1
mkdir -p build .runtime
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/delivery-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_delivery_postgres.py::test_simultaneous_receipt_and_last_publisher_slot_are_atomic tests/integration/test_delivery_postgres.py::test_owner_event_http_sdk_cli_fresh_proof_and_receipt_semantics tests/integration/test_delivery_postgres.py::test_peer_envelope_receipt_binding_and_owner_read tests/integration/test_delivery_postgres.py::test_existing_control_mutation_survives_ordinary_exhaustion tests/integration/test_delivery_postgres.py::test_monitor_and_inbox_processing_share_admission_lock_order tests/integration/test_delivery_postgres.py::test_storage_loss_never_acknowledges_a_new_event -v -x --tb=short --no-showlocals --junitxml=build/22-delivery-final.xml
'
