# Fencing producer contract v1

Ticket [43](issues/43-recovery-fencing-capture.md) starts from `7fb1582`.
The [approved specification](../framework/spec.md), [operations design](../framework/implementation-and-operations.md),
and [recovery evidence ADR](../../docs/adr/0002-independent-recovery-evidence.md) define the authority rules.

| ID | Transition and owner | Recoverable authority | Installed check |
| --- | --- | --- | --- |
| F1 | `DeliveryCoordinator.acquire` and `acquire_captured` replace an expired lease. | One new generation fences the previous holder. Ticket 31 already captures the intent, generation and immutable relay. Pin the attempt identity and keep the first SQL and monotonic deadlines on retry. | Independent intent precedes SQL. Interrupt SQL and publication. Check exact retry, competing holder, restart and retained evidence. |
| F2 | `DeliveryCoordinator.renew` extends a live lease for the same holder and generation. | The live deadline changes within one generation. Check the published acquisition and both live clocks before the renewal. | A pending acquisition blocks renewal and leaves the SQL deadline intact. A published live acquisition permits the same holder to renew. |
| F3 | `DeliveryCoordinator.fence` and dependent consumers check current authority. | A live guard checks the holder, generation, both deadlines and signed acquisition. Out-of-band enqueue checks the exact current proof under its storage lock. | Missing or pending proof keeps queues and quota intact. Publication permits the same eligible operation. Old dispatch claims and expired worker contexts fail closed. |
| F4 | PostgreSQL lease expiry and the process monotonic deadline deny use. | Expiry takes effect locally during custody failure. It keeps the old generation, pending proof and unknown effects. | Expire a lease with publication pending. Verify denial, unchanged generation and retained intent. |
| F5 | The protected registry floor accepts an exact operator revision in `JournalCustodian`. | A separate signed proof binds the old and new revision and registry digest. The protected registry supplies current producer identities and grants. | Interrupt before and after floor publication. Test denied writer access, exact retry, current grant checks, restart and rollback rejection. |
| F6 | `enroll_coordinator_capture` pins the real source and profile. `capture_fenced_baseline` fences source connections. | Ticket 31 supplies the local pin and baseline fence. Expose the pin as a producer hook. Preserve the source fence and baseline registration. | Check profile omission and substitution, and the installed baseline fence. Read evidence independently of the source. |

## Ordering and retention

For F1, reserve the intent in independent custody before source SQL.
Commit the generation and its immutable relay together.
Publish the signed terminal before acknowledging the lease or allowing dependent use.
Bind each new intent to the exact source profile, holder and generation.
Accept valid historical ticket 31 receipts.
Only the original process can recover its same live acquisition.
A different process can publish the relay and can acquire only after expiry.
An unresolved intent remains visible after a competing update or source loss.
An overdue attempt preserves its intent and cannot reset its process deadline.
If SQL shows no live lease, a later poll can reserve a new holder identity.

For F5, keep the protected registry file as the operator proposal.
Persist a signed intent before advancing the effective floor.
Publish the floor and its relay atomically.
Persist the signed terminal before any RPC uses the revision.
While proof is pending, deny RPCs and retain existing work evidence.
Reserve space for the terminal across restart.
Budget new stream records and anchors before accepting the revision.
Open newly registered streams after the terminal is durable.
Use the existing custody record key and a distinct signing domain.
Keep proof outside source SQL and separate from per-authority business histories.

Keep typed IDs, revisions, digests and fixed state in fencing records.
Keep credentials, configuration bodies and arbitrary text in their protected owners.
Apply existing frame, storage and request limits.
Retain prior generations and proofs within the bounded journal.
Ticket 49 owns epoch linkage and latest-state reconciliation.
Ticket 50 owns fresh work after restore. Quarantine stays in effect.
