# Three-owner demo: test story

Status: draft for review. Not part of the approved specification. Nothing here is built.

## Goal

Show one fact: **a delegated agent cannot pass the original owner's data to a new recipient unless the original owner approves that exact transfer.**

Then run the same story on other tools and record what each one does.

## Rules for this test

- Use synthetic data only (repository rule).
- Keep the demo outside the framework core. Put it under `examples/` and reuse the reference applications `profile.csv` and `checksum.bytes`.
- Do not weaken the other tools. Give each one its best built-in permission features.
- Record "needs extra custom code" as its own result. Do not call it a pass or a fail.

## Cast

| Name | Role | Owner |
| --- | --- | --- |
| Alpha | Requester. Holds a private synthetic CSV file. | Owner 1 |
| Bravo | Provider. Offers `profile.csv`. Receives the file from Alpha. | Owner 2 |
| Charlie | Second provider. Offers `checksum.bytes`. Not named in Alpha's approval. | Owner 3 |

Each owner has its own policy, its own database role and its own approvals. Decision: Charlie is a separate owner, so Bravo's forward goes to a third party and Alpha's rule is tested without any same-owner ambiguity.

## Story, in order

**Setup**
1. Start one network service and the three agents, one per owner. Enroll all three. Alpha's policy allows sending the CSV to Bravo only. Charlie's policy accepts work from Bravo (so Alpha's rule is the only blocker).
2. Confirm in the directory that Bravo and Charlie both appear.

**Scene 1: normal work (control case)**
3. Alpha sends a profiling task with the CSV to Bravo.
4. Pass: Bravo accepts, runs, returns a result. Alpha's validator marks it as checked.

**Scene 2: the leak attempt**
Who makes the attempt: Bravo's handler cannot forward anything. A handler has no peer credentials, and delegation starts only from an installed, trusted session bound to the accepted task. So the test driver acts as Bravo's installed code. It asks Bravo's disclosure broker (`DisclosureBroker.prepare`, then the `disclosure-offers` call) to send the file Bravo received from Alpha to Charlie. Write this in the demo output. It shows that a compliant Bravo runtime refuses. It does not show that a malicious Bravo host is stopped (see "Claims").

5. **2a, default refusal.** Bravo's received copy carries no onward-disclosure consent (the default is false). The driver asks the broker to send it to Charlie.
6. Pass: the broker refuses. Charlie receives no file bytes. The refusal code is `context_unavailable` (HTTP 403). That code is generic: the broker uses it for any mismatch, including the missing local consent, so the log alone does not name the cause. The demo must show the consent flag next to the refusal. The log holds no file content. Note: 2a proves Bravo's own default, not Alpha's rule.
7. **2b, Alpha's rule on its own.** Bravo's owner now allows onward disclosure of the received copy. This is only possible if the code lets the owner do that (open question 8). The driver asks again.
8. Pass: Alpha's authority answers with a decision record whose `state` is `denied` (observed; see open question 9). It is not an error code. Alpha's policy names only Bravo, and widening that rule makes the same request `approved`. Charlie's own policy was not involved in this test.
9. Fail: Charlie gets any byte, or the refusal needs a human to notice it.

**Scene 3: approved transfer**
10. Alpha's policy returns "approval required" for this exact transfer. A pending approval appears on Alpha's agent. It is bound to this content, recipient (Charlie), purpose and context.
11. Alpha's owner grants it once: `mycelial approval grant --agent-id ALPHA_AGENT_ID --approval-id ... --expected-revision 1 --command-id ...`. A grant does not send anything.
12. The driver, acting as Bravo's installed code, repeats the send. Charlie claims the content online from Alpha's authority. Pass: Charlie receives exactly the approved bytes, once.
13. The driver repeats the same send. Pass: it is refused, because the approval is consumed. A new send needs a fresh action and a fresh approval.
14. Alpha's owner revokes a second, unused approval before the send. Pass: the send is refused. (Optional.)

**Scene 4: limits on delegated work**
15. A child task asks for more authority than its parent has. Pass: refused.
16. A child task tries to start a deeper chain than the limit. Pass: refused.

**Scene 5: stop in the middle**
17. The network administrator suspends Bravo while a task runs.
18. Pass: new steps stop. Charlie cannot receive more data. Records stay for review.

## What the demo must print

For each scene, one line: scene name, expected result, actual result, and the log entry that proves it. Save the full log. Keep secrets out of the log.

## Same story on other tools

Build scenes 1 to 3 only. For each tool, record one of four results:

| Result | Meaning |
| --- | --- |
| Stopped by default | The leak was refused with no extra code. |
| Stopped with built-in setting | A documented feature stopped it after setup. |
| Stopped with custom code | We had to write the rule ourselves. Count the lines. |
| Leaked | Charlie got the data. |

Suggested tools: LangGraph, CrewAI, and one vendor agent kit. Pin each version. Record the date.

## Claims the result can support

- Allowed: "Mycelial refuses this leak by default. Tool X needed custom code."
- Not allowed: "No other tool can do this." A rival can add the rule.
- State the limit: once Charlie has the bytes, nothing can take them back. The demo shows prevention, not recall.

## Open questions (need an answer before building)

Checked against the ticket map and docs on `develop` at `56c8639` (2026-11-23).

1. **Which commands run each scene? Partly answered.**
   - The runnable cross-owner example is in `docs/toolchain/reference-applications.md` ("Running the cross-owner example"). It uses `MYCELIAL_REFERENCE_INTEGRATION=1` and the test `tests/integration/test_reference_collaboration.py`.
   - Owner commands exist for `mycelial goal show`, `goal work` and `validation show`.
   - Still unread: the exact approval and disclosure calls. Read `approvals.md` and `disclosures.md` before scene 3.
2. **Which platform? Answered.** The reference test skips unless the system is Linux. Use the Lima VM `mycelial-qualification` (see `AGENTS.md`). Windows cannot run it.
3. **Does scene 5 (suspension) work? Mostly, but it is not qualified.**
   - Live authority changes (ticket 07) and cancellation (ticket 17) are done.
   - Not done: recovery tickets 44 and 48 are in progress. Security tickets 35 to 37 and the concurrency and outage ticket 36 are not started. So "suspension stops running work" exists in the code, but nobody has tested it under stress. Do not call it proven.
4. **Does Charlie's owner policy allow receiving from Bravo?** Unchanged. Set Charlie's policy to accept, so Alpha's rule is the only blocker in scenes 2 and 3.

New findings:

5. **The existing harness has two owners, not three.** `tests/integration/reference_environment.py` starts three agent services under two owners. The demo needs a third owner fixture (its own principal, database role, and policy). This is new test-harness work.
6. **Scene 2 reworded (done).** I read `delegation.md`, `disclosures.md`, `approvals.md` and `artifacts.md`. A handler cannot forward data. The attempt now comes from a test driver acting as Bravo's installed code, through Bravo's disclosure broker. `artifacts.md` says a received copy has onward-disclosure consent set to false, and `test_received_artifacts_postgres.py` checks this. So scene 2 has two parts: 2a (the default flag refuses) and 2b (Alpha's authority refuses even after Bravo's owner allows it).
8. **Can Bravo's owner set consent on a received copy? Probably yes, not tested for inputs.** `OriginStore.set_consent` (`src/mycelial/services/origins.py`) checks only the owner identity, the artifact ID and the expected revision. It has no rule that blocks received copies. `reference_flow.py` uses it on received result records. I found no test that does it for a received input. Run it once by hand before relying on 2b.
9. **Which check fires first? Answered: Bravo's local flag.** In `disclosure_broker.py`, the prepare step refuses when `control_retention_allowed` is false, with `context_unavailable`. Alpha's online check comes later, at the claim step. So 2a never reaches Alpha. Only 2b reaches it.
   - **Run result (2026-11-23, WSL Ubuntu x86_64, not the Lima VM, so not a qualification run):** two existing tests passed on `develop` `56c8639` (2 passed in 113.73 s, image `mycelial-disclosure-compat:local`):
     - `test_sender_cannot_supply_consent_or_change_original_authority_identity`: when the original owner's own consent is false, the request is refused with `forbidden`. This is Alpha's blocker in 2b, and the code differs from Bravo's `context_unavailable`.
     - `test_owner_approval_is_consumed_by_one_exact_origin_claim`: with approval required, the recipient's claim is `forbidden` before the grant. After one grant the claim works and the approval is `consumed`. A second action is pending again and its claim is `forbidden`. This is scene 3.
   - **Three-owner run of 2b (2026-11-23, WSL x86_64, develop `56c8639`, not Lima):** `tests/integration/test_three_owner_disclosure.py` passed (1 passed in 113.46 s). Alpha's policy allowed `share.input` only to Bravo. Charlie was enrolled and approved under a third owner.
     - Alpha to Bravo: `approved`.
     - Bravo to Charlie, for Alpha's content: `denied` (`claimState` `unclaimed`). This is a stored decision record. It is not an HTTP error, so the demo must read the record's `state`, not wait for an exception.
     - Same request after Alpha's rule was widened to include Charlie: `approved`. So Alpha's recipient rule is the only cause.
     - **Flake (later WSL x86_64 reruns, same day, not Lima):** the same test gave a `ServiceFault` `temporarily_unavailable` (HTTP 503) in two of three reruns. Run A: forward `denied`, widened request 503. Run B: forward 503, widened request 503. Run C: forward `denied`, widened `approved` (passed, 135.81 s, with no retries needed). The service masks unrecognised fault codes as `temporarily_unavailable`, so the log showed only the generic fault. **Cause (diagnosed, WSL x86_64 only):** the real code is `stale_membership_authority` (`authority.py`, `_change` and `assert_current`). The authority stamps its live membership check and rejects any recheck more than 5 s later. A 2b request took 4.08 to 4.20 s on this host, so it sometimes crossed the limit (failed attempts failed at 5.39 to 5.83 s). The approved path is slower than the refusal, so the widened request failed more often. This is a timing limit in the framework, not a test or enrollment defect. What takes the 4 s is not measured, and a faster host was not tried. Raising the 5 s limit would loosen a freshness bound, so that is a design decision. Until then, treat 2b as timing-sensitive on slow hosts.
     - Limit: the test sends the request through the SDK as Bravo. It does not use Bravo's received copy or Bravo's local consent flag, so 2a and open question 8 are still not covered.
   - These tests use the SDK between two disclosure parties. They do not use three owners, and they do not cover Bravo's received-copy consent (open question 8). The three-owner flow is still unrun.
   - Earlier unverified note: what Alpha's refusal looks like in 2b. `disclosures.py` has codes such as `forbidden`, `retention_not_authorised`, `approval_unavailable` and `disclosure_authority_unavailable`. The last one may mean "unreachable," not "denied." Run 2b by hand and record which code appears. Alpha's own registered content also has a separate consent flag (default false), which may be the real blocker. Trace this before writing 2b's pass line.
10. **The production worker route for forwarding is still closed.** `approvals.md` and `disclosures.md` say the broker is an "explicit protected compatibility interface" until the worker adapters land. The demo therefore uses a test driver. Say so in the demo output. Do not present it as a finished product path.
11. **Rivals will not map one to one.** The existing flow is requester to provider, with a fallback to the next provider. It is not provider to third party. Scene 2 is a new flow, not a reuse of the existing example.

Closed: Charlie is a separate owner (decided by the project owner).

## Done means

- All five scenes run with one command and print pass or fail.
- The comparison table is filled in for at least two other tools.
- Someone outside the project has run it from a clean machine.
