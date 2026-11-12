#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=/tmp/29-linux-final.xml'
.venv/bin/python tools/check.py > /tmp/29-linux-final.log 2>&1
uv build --wheel --no-build-isolation --offline --out-dir /tmp/29-final-linux-dist > /tmp/29-final-linux-build.log 2>&1
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py > /tmp/29-final-linux-manifest.json
