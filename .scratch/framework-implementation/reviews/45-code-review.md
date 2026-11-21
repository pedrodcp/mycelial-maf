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
