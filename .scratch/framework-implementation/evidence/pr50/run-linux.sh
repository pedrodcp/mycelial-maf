#!/bin/bash
# PR #50 (cached optimized Keycloak image): Lima VM timing and regression run.
#
# Runs in the current directory, which must be an extracted source tree. That
# lets the same script measure a develop baseline, which does not contain it.
#
# Usage:  bash <path-to>/run-linux.sh <label>
#   label  baseline | candidate   (names the logs, results and summary)
#
# Host (macOS), from any checkout with both refs fetched. Use git archive, as
# ticket 45 does: the older evidence/18 exporter omits the examples/ tree.
#   git fetch origin
#   git archive --format=tar.gz -o /tmp/mycelial-pr50.tar.gz origin/codex/faster-integration-fixtures
#   git archive --format=tar.gz -o /tmp/mycelial-pr50-base.tar.gz origin/develop
#   limactl copy /tmp/mycelial-pr50.tar.gz mycelial-qualification:/tmp/mycelial-pr50.tar.gz
#   limactl copy /tmp/mycelial-pr50-base.tar.gz mycelial-qualification:/tmp/mycelial-pr50-base.tar.gz
#
# VM, candidate:
#   caffeinate -is limactl shell mycelial-qualification bash -lc '
#     mkdir -p "$HOME/mycelial-qualification/src/pr50" &&
#     cd "$HOME/mycelial-qualification/src/pr50" &&
#     tar -xzf /tmp/mycelial-pr50.tar.gz &&
#     bash .scratch/framework-implementation/evidence/pr50/run-linux.sh candidate'
#
# VM, baseline (develop does not contain this script, so run the candidate's copy):
#   caffeinate -is limactl shell mycelial-qualification bash -lc '
#     mkdir -p "$HOME/mycelial-qualification/src/pr50-baseline" &&
#     cd "$HOME/mycelial-qualification/src/pr50-baseline" &&
#     tar -xzf /tmp/mycelial-pr50-base.tar.gz &&
#     bash ../pr50/.scratch/framework-implementation/evidence/pr50/run-linux.sh baseline'
#
# Each run takes roughly 25-40 minutes. Results stay in build/pr50-<label>-*.
#
# Steps: frozen offline install, service image, tools/check.py, then the live
# authority module cold (optimized issuer images removed first) and warm, then
# the identity/human-login and services modules. A failing step is recorded and
# the run continues, so one run yields a complete summary. Only images in the
# mycelial-keycloak-optimized repository that no container uses are removed.
set -uo pipefail
umask 027

label=${1:-}
case "$label" in
  baseline | candidate) ;;
  *)
    echo "usage: run-linux.sh baseline|candidate" >&2
    exit 2
    ;;
esac
if [[ ! -f pyproject.toml || ! -d tests/integration ]]; then
  echo "run from an extracted mycelial-maf source tree" >&2
  exit 2
fi

# MYCELIAL_TOOLCHAIN_ENV only exists for dry runs outside the VM.
# shellcheck source=/dev/null
source "${MYCELIAL_TOOLCHAIN_ENV:-$HOME/mycelial-qualification/toolchain-env.sh}"
unset PYTHONPATH PYTEST_PLUGINS PYTEST_ADDOPTS
# Start from no opt-ins; each step enables exactly its own.
while IFS= read -r name; do unset "$name"; done < <(compgen -e | grep -E '^MYCELIAL_.*_INTEGRATION$' || true)
export DOCKER_CONTEXT=default PYTHONUNBUFFERED=1
export MYCELIAL_SERVICE_IMAGE=mycelial-pr50-compat:local

mkdir -p build .runtime
prefix="build/pr50-$label"
summary="$prefix-summary.tsv"
printf 'step\texit\tseconds\n' > "$summary"

# Run one step, log its output, and append exit code and wall seconds.
step() {
  local name=$1
  shift
  local started=$SECONDS
  echo "== $label: $name"
  "$@" > "$prefix-$name.log" 2>&1
  local code=$?
  printf '%s\t%s\t%s\n' "$name" "$code" "$((SECONDS - started))" >> "$summary"
  echo "   exit $code in $((SECONDS - started)) s"
}

# The fixtures refuse to start at 80 % disk use; stop before wasting a run.
docker_disk_percent() {
  df -P /var/lib/docker | awk 'NR == 2 { sub("%", "", $5); print $5 }'
}

disk() {
  df -P /var/lib/docker
  docker system df
  docker images mycelial-keycloak-optimized --format '{{.Repository}}:{{.Tag}} {{.ID}} {{.CreatedSince}}'
}

frozen_install() {
  uv sync --frozen --all-groups --no-editable --no-build-isolation \
    --reinstall-package mycelial-maf --offline
}

# Build the service image under one fixed tag; drop the image it replaces when
# no container uses it, so baseline and candidate runs do not accumulate images.
service_image() {
  local previous current
  previous=$(docker image inspect --format '{{.Id}}' "$MYCELIAL_SERVICE_IMAGE" 2> /dev/null || true)
  .venv/bin/python -c \
    "from tools.service_image import prepare_image; prepare_image(image='$MYCELIAL_SERVICE_IMAGE')" ||
    return
  current=$(docker image inspect --format '{{.Id}}' "$MYCELIAL_SERVICE_IMAGE")
  echo "service image $current"
  if [[ -n "$previous" && "$previous" != "$current" &&
    -z "$(docker ps -aq --filter "ancestor=$previous")" ]]; then
    docker image rm "$previous"
  fi
}

quality() {
  PYTEST_ADDOPTS="--tb=short --no-showlocals --junitxml=$prefix-quality.xml" \
    .venv/bin/python tools/check.py
}

# Force a cold build for the next issuer start. Only this PR's repository, and
# only images no container (running or stopped) was created from.
remove_optimized_images() {
  local image
  while IFS= read -r image; do
    [[ -z "$image" ]] && continue
    if [[ -n "$(docker ps -aq --filter "ancestor=$image")" ]]; then
      echo "kept $image: a container uses it"
      continue
    fi
    docker image rm "$image"
  done < <(docker images mycelial-keycloak-optimized --format '{{.Repository}}:{{.Tag}}')
}

# pytest under a private Secret Service session, as in earlier qualification runs.
# Arguments: result name, then the test paths. Opt-ins come from the caller's env.
components() {
  local name=$1
  shift
  XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/pr50-$label-$name-credentials.XXXXXX")
  export XDG_DATA_HOME
  dbus-run-session -- bash -e -c '
    .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" |
      gnome-keyring-daemon --unlock --components=secrets > /dev/null
    name=$1
    shift
    .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py "$@" \
      -v --durations=15 --tb=short --no-showlocals --junitxml="$PREFIX-$name.xml"
  ' mycelial-pr50 "$name" "$@"
}

# Each module group exports only its own opt-ins, inside a subshell.
authority() {
  (
    export MYCELIAL_AUTHORITY_INTEGRATION=1
    components "$1" tests/integration/test_live_authority.py
  )
}

identity() {
  (
    export MYCELIAL_IDENTITY_INTEGRATION=1 MYCELIAL_NATIVE_CREDENTIALS_INTEGRATION=1
    components identity \
      tests/integration/test_service_identity_keycloak.py \
      tests/integration/test_human_login_keycloak.py
  )
}

services() {
  (
    export MYCELIAL_SERVICE_INTEGRATION=1
    components services tests/integration/test_services_postgres.py
  )
}

export PREFIX=$prefix
step disk-before disk
percent=$(docker_disk_percent)
if ((percent >= 79)); then
  echo "docker disk at $percent %; free space before running (fixtures stop at 80 %)" >&2
  exit 3
fi
step install frozen_install
step image service_image
step quality quality
step remove-optimized remove_optimized_images
step authority-cold authority authority-cold
step authority-warm authority authority-warm
step identity identity
step services services
step disk-after disk
if [[ -f build/identity-provider-manifest.json ]]; then
  cp build/identity-provider-manifest.json "$prefix-provider-manifest.json"
fi

echo
column -t -s $'\t' "$summary"
echo "logs and results: $prefix-*"
