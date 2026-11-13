# Ticket 31: first fencing enrollment and actual source binding

Frozen three-file candidate from `8b54b76`, exported as
`/private/tmp/31-fence-enrollment-candidate`. Independent fresh Standards and Spec
reviews each report zero actionable findings; neither reviewer ran the VM.

The actual red (8.74s) retained a first fencing intent, interrupted the source
before SQL, then observed a new process omitting its profile acquire usable
generation 1. Enrollment now commits before any custody call. Its one-time control
charge is 4,096 bytes; the existing per-generation charge remains 8,192 bytes.
Actual DB kind/instance/owner/network is checked against settings and profile at
every guard, including the unenrolled path. The old orphan remains uncertain.

All three affected installed regressions pass (30.14s): unavailable custody,
committed-source publication failure/retry and first-intent profile omission.
They use genuine PostgreSQL/TLS, runtime roles, Unix UID/key registration and
custody. Unused IdP startup was removed from the older SDK cases; these are not
OIDC authentication tests. Native Ruff/format/mypy pass (334 files).

A further characterization passes (8.51s) with actual DB B and settings/profile
claiming authority A. The actual guard denies before enrollment, generation,
quota, relay or independent journal mutation. No production correction was needed
for this added characterization. Raw logs/XML/build evidence are in `evidence/31/`.

Source coverage remains empty. Membership, broader accounting/content writers,
fenced baselines, epoch procedures, live reconciliation and final whole-ticket
validation remain pending. No reference-host or release qualification is claimed.
