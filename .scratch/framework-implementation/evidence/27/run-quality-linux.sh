#!/bin/bash
set -euo pipefail
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/knowledge"
PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=build/27-linux-quality.xml' .venv/bin/python tools/check.py > build/27-linux-quality.log 2>&1
.venv/bin/python -m uv build --no-build-isolation > build/27-linux-build.log 2>&1
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py > build/27-linux-manifest.json
sha256sum dist/*.whl > build/27-linux-wheel.sha256
