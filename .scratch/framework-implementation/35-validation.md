# Ticket 35 validation record

These results show the tested attacks on one Linux platform. They do not show that no other
attack exists. No attack found a weakness, and the product did not change in this ticket.

## Tested platform

Linux x86-64, Python 3.14.11, PostgreSQL 17.12, Keycloak 26.8.4 with TLS. The new tests ran with
the services in containers. The older tests ran with the same services as host processes.

## Changed sign-ins

`tools/hostile_tokens.py` changes one part of a valid sign-in in 38 ways. Each forged token gets a
correct proof, so only the token is wrong.

| Group | Examples |
| --- | --- |
| 17 tokens | No algorithm, a public key used as a secret, an attacker's key with the issuer's key name, a key or key address inside the token, more scopes, a later end, a cut signature |
| 16 proofs | Another key, method, path or receiver; old, future, incomplete or unsigned; a private or secret key inside |
| 5 others | Bearer, no token, no proof, and a proof used as a token |

- `test_service_identity.py` runs all 38 against the verifier in each normal check.
- `test_hostile_identity_postgres.py` runs them against a real service with a real issuer, and
  also a stolen token of another agent. Each answer was `401 unauthenticated`, so an attacker
  does not learn the reason. The unchanged sign-in passed before and after.
- Two `Authorization` headers and a token in the address are refused, and the answer does not
  repeat the token.
- One proof sent four times at the same moment was used once. It was refused after a restart.

## Search for secrets

`test_hostile_identity_postgres.py` sends a full request with private input, and refused calls.
It then searches every table of both owners' databases and the logs of three services.

- Tokens, proofs, token signatures, private sign-in and proof keys, and database passwords: none
  found, as plain text or as hexadecimal text.
- The private input is only in the three tables for private content where it belongs. It is in no
  control table and no log.
- The search finds the input where it must be, so an empty result is not a broken search.

Limit: the test does not search the memory of a running service or the issuer's own storage.

## Criteria and tests

| Criterion | Tests |
| --- | --- |
| Tokens, assertions, proofs, replay races, rotation | `test_service_identity_keycloak.py`, `test_service_identity.py`, `test_hostile_identity_postgres.py`, `test_live_authority.py` |
| Browser sign-in with a second factor, automation, roles | `test_human_login_keycloak.py`, `test_human_login.py`, `test_policy_postgres.py`, `test_operation_refusals_postgres.py`, `test_network_directory.py` |
| Rule changes against approvals and waiting work; old worker sessions; failed checks | `test_approvals_postgres.py`, `test_policy_postgres.py`, `test_decisions_postgres.py`, `test_restricted_workers.py` |
| Origins, content, purpose, recipient, claimant, reuse, outage, open streams | `test_disclosure_postgres.py`, `test_disclosure_broker_postgres.py`, `test_three_owner_disclosure.py`, `test_artifacts_postgres.py` |
| Effect ledger, safe errors, secrets | `test_approvals_postgres.py`, `test_broker_postgres.py`, `test_hostile_requests_postgres.py`, `test_hostile_identity_postgres.py` |

`test_artifacts_postgres.py`, `test_broker_postgres.py`, `test_restricted_workers.py` and
`test_hostile_requests_postgres.py` passed for [ticket 37](37-validation.md) on the same day.

## Commands and results

| Command | Result |
| --- | --- |
| `pytest tests/integration/test_hostile_identity_postgres.py` (containers) | 2 passed |
| `pytest` with the 12 older identity, policy, approval and disclosure files (host processes) | 111 passed, 2 skipped (they need the restricted engine; both passed in the restricted workers run of ticket 37) |
| `tools/check.py` | 1452 passed, 1092 skipped (they need real services or another user) |

## Acceptance

| IDs | Evidence of this ticket |
| --- | --- |
| A02, A17, A58, A59, A63, A81 | `test_service_identity_keycloak.py`, `test_hostile_identity_postgres.py`, `test_operation_refusals_postgres.py` |
| A60 | `test_human_login_keycloak.py`, `test_owner_commands_postgres.py` |
| A12, A61 | `test_live_authority.py` |
| A24 | `test_network_directory.py`, `test_live_authority.py` |
| A18, A30, A64, A65 | `test_policy.py`, `test_policy_postgres.py`, `test_decisions_postgres.py` |
| A08, A66 | `test_approvals_postgres.py`, `test_disclosure_postgres.py` |
| A53, A62 | `test_decisions_postgres.py`, `test_restricted_workers.py`, `test_broker_postgres.py` |
| A09, A73 | `test_disclosure_postgres.py`, `test_disclosure_broker_postgres.py`, `test_three_owner_disclosure.py` |

This is one slice of each ID. The other tickets of each ID in the map keep their own evidence.
