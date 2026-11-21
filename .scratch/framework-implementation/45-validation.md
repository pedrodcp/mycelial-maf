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

The first diagnostics retry keeps the same wheel and image. The broker source
restarts after a committed effect observation and publishes the same receipt.
The destination receives one effect. Record the remaining cases with the final run.
