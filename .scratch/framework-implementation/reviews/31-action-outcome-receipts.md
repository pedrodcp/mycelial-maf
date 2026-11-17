# Ticket 31: authenticate retained action outcome receipts

Status: two installed claim/outcome cases pass (139.87s); normal outcome publication
compatibility passes (1 case, 70.00s). Baseline `21460be`, updated 2026-11-16.

The real broker publishes a claim and performs one actual HTTPS operation. Its
source then exits after receipt SQL but before independent outcome publication.
The original receipt keeps effectState unknown; the destination independently
records one effect. A changed local progress marker previously let exact execute
retry acknowledge that receipt while independent outcome custody remained pending
(red 87.74s). The retry did not repeat the effect.

The guard now authenticates both outcome receipts, exact deterministic observation
transaction, capsule/action/phase/binding/sequence and its authenticated prerequisite
claim record hash. It compares actual stored claim identity, original receipt digest,
response status and result digest against the retained capsule. It reads control
metadata only and adds no custody RPC while SQL locks are held. Unknown business
effects remain unknown; no spent claim, original clock or receipt is replaced.

The paired claim/outcome regression passes (2 cases, 139.87s), requiring unchanged
spent claim/clock/receipt, unchanged independently pending transaction and prefix,
and the same observed destination effect count (zero before claim publication,
one after the real HTTP operation). The fixture uses a closed choice of two local
progress tables; custody, keys, permissions and clocks remain unchanged.

## Standards

Final review reports zero actionable findings. The initial P1 alleged coordinated
changes to the capsule and actual receipt could reuse authentic receipts. On
reinspection the reviewer withdrew it: v0047's immutable-record trigger rejects
capsule/intent updates and deletion, and the runtime is not the object owner.
No permitted runtime SQL sequence supported the proposed bypass. This is not
reported as an implemented fix or reproduced product failure.

## Spec

Independent review reports zero actionable within-slice findings. It confirms
matching terminal evidence before acknowledgement/dependent use, actual-source
receipt checks, authenticated prerequisite linkage and preserved unknown effects.
Broader authoritative effect reconciliation remains explicitly pending.

Review totals: Standards 0; Spec 0. Native Ruff/format/strict mypy (370 files),
imports and contract/document checks pass before commit.

## Reproduction and limits

Use `run-action-outcome-receipt-linux.sh` after frozen reinstall and installed image
rebuild. Positive compatibility uses the same image and
`MYCELIAL_RECOVERY_ACTION_OUTCOME_INTEGRATION=1 .venv/bin/python -m pytest
tests/integration/test_recovery_action_outcome_postgres.py::test_observed_action_receipt_has_independent_custody_before_acknowledgement
-v --tb=short --no-showlocals --junitxml=/tmp/31-outcome-receipt-compatibility.xml`.

Exact red XML is preserved in deterministic `.xml.raw.gz`; readable XML normalizes
only pytest trailing whitespace. These are local component tests using the agreed
protected broker context, actual TLS PostgreSQL, live membership and HTTPS.
They establish no production worker/OIDC/workload/release qualification, complete
source scope, trusted baseline, positive restored work or whole-ticket readiness.
No hosted Actions were dispatched.
