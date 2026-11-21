# Ticket 45 validation

The [action matrix](45-action-matrix.md) names the behavior under test. Test
through the installed SDK or documented compatibility boundary. The first
candidate is `c6e90e5fbd4594db0a1f46c24ff0a8f19ef83590`.

## First candidate

- The source archive SHA-256 is `0dd55080a0e9624d25ae850178d043b7f0d5ee84e83ed3ea8a76c649f4101377`.
- The VM and native wheel SHA-256 is `8cf4884bfba2029c81b1a46b68b3790d14a9c7f3919b65c5ec355312336079dc`.
- All 353 installed package files match the source and the compatible image.
  The package manifest SHA-256 is `e27eab10ae78d69d47475d0dc4750edd4e51209c1bd508274640ec3b9939e2a9`.
  The image ID is `sha256:0f2989b52b32cabaf863d66f74a8854dc670633d04b8bfecb15fcda62d17be11`.
- The frozen lock passes. The full native check stops at a formatter
  difference in `recovery.py`. Strict type checking passes 38 touched files.
- The first VM run collects 12 cases. Two approval tests fail in the body
  and one broker setup reaches `fixture_postgres_disk_pressure_80`.
  Stop that run with SIGINT in 105.17 seconds. Keep the partial results.
- The first approval test reads the record hash at the wrong envelope level.
  The source-loss test exposes a missing typed intent in restore prefix parsing.
  The follow-up corrects the assertion and admits the typed pair to the
  authenticated prefix. The new pair does not enable restored action authority.

The Linux compatibility VM has four ARM64 vCPUs and 6 GiB RAM. The selected
fixtures use 512 MiB per database and two CPUs per agent. The storage guard
stays at 80 percent. The first candidate starts at 79 percent after its image build.

Remove only four unused compatibility image tags after verifying each has no
containers. Retain prior source archives and all test logs. Disk use falls to
78 percent. Inspect four exact build-cache candidates and prune the ones that
still qualify as reclaimable and unshared. Only
`r149gxfol6m8ix145tiirt2n3` remains eligible. Disk use falls to 77 percent.

```sh
docker ps -aq --filter "ancestor=$image"
docker image rm mycelial-work-auth-debug:local mycelial-work-shared-debug:local \
  mycelial-work-debug:local mycelial-pr46-4549048:local
docker buildx du --filter id=r149gxfol6m8ix145tiirt2n3 --format=json
docker buildx prune --force --filter id=r149gxfol6m8ix145tiirt2n3
df -P /var/lib/docker
```

The first diagnostics retry keeps the same wheel and image. Five of seven
cases pass in 499.90 seconds. They cover the broker proposal, legacy receipt,
authoritative reconciliation, original disclosure claim, and disclosure send.
The broker source restarts after a committed reconciliation and publishes
the same receipt. The destination receives one effect.

The no-send case fails at policy registration with `journal_profile_required`.
The test uses an unconfigured writer after the source enrolls for capture.
The configuration claim returns `temporarily_unavailable` on its first SDK call.
Review identifies the missing narrow marker update grant.

The `087eebc` native run passes 525 tests with 831 opt-in skips in 182.06
seconds. The full quality check takes 209.43 seconds. The second review
identifies additional source corrections before the next VM run.

After the diagnostics run, remove only the unused `mycelial-ticket45-c6e90e5:local`
image and its verified unshared cache records
`wzxf2gktodqvcpstxistgrvul` and `lqybab8mabheqrfus5co1eybu`.
The source archive and logs stay available. VM disk use falls to 76 percent.

## Pinned native commands

Use the source commit in the results below. Install the wheel from a full
archive.

```sh
git archive --format=tar.gz -o "/tmp/mycelial-ticket45-$pin.tar.gz" "$pin"
project='/Users/pepinhei/Documents/ChatGPT/multi-agent-framework'
archive="/tmp/mycelial-ticket45-$pin.tar.gz"
candidate=$(mktemp -d "/tmp/mycelial-ticket45-$pin-native.XXXXXX")
shasum -a 256 "$archive"
tar -xzf "$archive" -C "$candidate"
cd "$candidate"
export UV_CACHE_DIR="$project/.runtime/uv-cache"
"$project/.venv/bin/uv" sync --quiet --frozen --all-groups --offline \
  --no-editable --no-build-isolation --python "$project/.venv/bin/python"
.venv/bin/uv build --wheel --offline --no-build-isolation
.venv/bin/uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py
shasum -a 256 dist/mycelial_maf-*.whl
PYTEST_ADDOPTS="--tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/mycelial-ticket45-$pin-native.xml" \
  /usr/bin/time -p .venv/bin/python tools/check.py
```

## Pinned compatibility VM commands

Copy the same archive and run inside the existing VM under its validation lock.

```sh
limactl copy "/tmp/mycelial-ticket45-$pin.tar.gz" \
  "mycelial-qualification:/tmp/mycelial-ticket45-$pin.tar.gz"
```

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
exec 9>"$HOME/mycelial-qualification/.ticket44-validation.lock"
flock -w 120 9
archive="/tmp/mycelial-ticket45-$pin.tar.gz"
candidate="$HOME/mycelial-qualification/src/ticket45-$pin"
export MYCELIAL_SERVICE_IMAGE="mycelial-ticket45-$pin:local"
sha256sum "$archive"
mkdir -p "$candidate"
tar -xzf "$archive" -C "$candidate"
ln -s "$HOME/mycelial-qualification/src/ticket44-db4428d/.venv" "$candidate/.venv"
cd "$candidate"
uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation
.venv/bin/python -c 'from tools.service_image import prepare_image; import os; print(prepare_image(image=os.environ["MYCELIAL_SERVICE_IMAGE"]))'
uv pip install --quiet --offline --reinstall --no-deps --python .venv/bin/python dist/mycelial_maf-*.whl
.venv/bin/python /tmp/mycelial-ticket44-verify-package.py "$MYCELIAL_SERVICE_IMAGE"
sha256sum dist/mycelial_maf-*.whl
docker image inspect --format '{{.Id}}' "$MYCELIAL_SERVICE_IMAGE"
df -P /var/lib/docker
```

The package verifier compares each tracked file to the wheel and service
container. The archive pins both the test code and the fixture settings.
