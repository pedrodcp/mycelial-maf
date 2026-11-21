# Ticket 45 independent reviews

Standards and Spec review `c6e90e5` against `5b6e2b7` in parallel. They
record the following corrections for the next candidate.

## Standards

| Finding | Correction |
| --- | --- |
| An owner read can leave a committed expiry pending after custody returns. | Authorize the exact retained relay, publish outside SQL, then recheck the current approval. |
| Different journal epochs can split a claim from reconciliation. | Check both configured profiles name the same authority, stream, epoch and custodian. |
| The relay trigger does not prove the owner commits it in the same transaction. | Deferred source guards compare the event marker and owning transaction. Only mandatory restrictions can use explicit gaps. |
| Some owners construct duplicate action capture helpers. | The changed approval and configuration owners reuse the store helper. |

## Spec

| Finding | Correction |
| --- | --- |
| Exact requester retry can leave the approval proposal pending. | Republish the stored proposal before the requester enters its guarded transaction again. |
| Early pre-send broker refusals miss outcome custody. | Record only definite local refusals. Preserve the original identity and absent claim. |
| Reconciliation cannot resume a transport relay after loss of the worker session. | The trusted adapter verifies the original claim and publishes the retained relay without sending. |
| A pending policy revocation can prevent the local disclosure restriction. | Read the locked local epoch for denial. Require policy proof before positive use. |
| An owning rollback can remove lazy approval expiry. | Recheck the exact elapsed approval in a control transaction after the owning transaction rolls back. |

The [validation record](../45-validation.md) records installed evidence and
qualification limits. Both axes recheck the corrected source.

## Recheck at `087eebc`

### Standards

- Grant only the configuration claim marker update. Check that privilege at
  readiness. Keep the request digest immutable to the runtime role.
- Add the v78 physical backup catalog. Keep the safe archive views.
- Save the requester claim and its marker in one write. Verify its attempt
  charge in the same transaction.
- Validate the legacy claim pin before enrolling another action profile.
- Permit a deferred gap for a definite unclaimed refusal.
- Read local policy revocation through the existing activation slot query.
- Bound the task view's action evidence scan and retain uncertainty on overflow.

### Spec

- Retain an explicit no-send gap during custody outage.
- Classify an explicit policy denial before the approval-path mismatch.
- Require published supplemental proof before using a known legacy receipt
  for a dependent decision. Preserve read-only inspection.
- Link the new action boundaries to evidence in the source inventory.

## Later review findings

Standards identifies pending publication before mandatory expiry and an
unbounded continuation scan at `474c024`. The retry now commits local
restriction before proof use. The continuation ledger refuses overflow.
Standards verifies both fixes at `1e59b94`.

Spec at `474c024` requires historical grant replay to use its own terminal.
It requires the disclosure restriction before private reads and spent-only
action scanning. It verifies these fixes at `1e59b94` and verifies the
authorized control-only broker refusal at `04e6823`.

Standards at `04e6823` requires that the broker preserve the owning approval
restriction when it records a no-send outcome. The outage case checks both
local restrictions and their pending gaps.
