# Identity and membership: approved Q3 design

Approved: 2026-11-05. Updated: 2026-11-05.
This formalises the [approved package](../../../.scratch/framework/identity-and-membership-proposal.md).
These are design records, not implemented authentication or proof of security.
Numeric windows are Q4; concrete library/Keycloak configuration and deployed
cryptographic, TLS and revocation tests are Q6/Q7.

## Trusted authorities and record meanings

The network issuer is trusted for network identities. Each owner separately
controls its management issuer, management principals and private policies.
An issuer compromise can undermine the identities it issues. No universal
malicious-agent prevention or trustless identity is claimed.

All records below are selected through local `$defs` in
[protocol.schema.json](protocol.schema.json). They are private control records;
they are not new peer message types. Only their owning authority may write them.
Trusted identifiers and endpoints come from authorised configuration or records,
never claims supplied by a caller to bootstrap its own permission.

| Record | Meaning and writer |
| --- | --- |
| `IdentityTrustProfile` | Owner-configured issuer/discovery/JWKS, audiences, algorithms, token-purpose/client mapping, MFA assertion and numeric-limits reference. The network profile binds one network; an owner profile binds one owner. |
| `PrincipalBinding` | Registry mapping exact issuer, subject and OAuth client to one stable principal, its kind, allowed scopes and owner/agent/network relationships. Network identities are registered by the network authority; private management identities by that owner. |
| `MembershipRecord` | Network-authority record of an agent's membership, with immutable identity/owner binding and monotonically increasing revision. Enrollment creates requested status at revision 1 (creation compares against absent revision 0); the single administrator decides admission and later changes. |
| `NetworkAuthorityRecord` | Exactly one current administrator and the network service principal. These must resolve to active network-admin/network-service bindings for this profile/network; they are distinct principals. |
| `AccessTokenClaims` | Minimal projection of required decoded claims after a maintained library validates the real signed token. This object is never accepted from a request body as authentication. |
| `JobSessionRecord` | Runtime-owned authority for exactly one local job/generation/context. No credential value or full agent token is stored in this record. |
| `ProofReplayRecord` | Receiver-owned record consumed atomically before a protected operation. Uniqueness is `(receiverId, keyThumbprint, proofId)` across replicas and restart for the entire accepted window. |
| `KeyLifecycleRecord` | Public-key lifecycle metadata only. `subjectRef` resolves to the configured issuer for issuer keys or a registered principal for client/proof keys. Key changes require the corresponding operator/owner authority. |

Use unique exact principal mappings and one membership per network/agent.
No second active agent binding may silently alias that identity. An agent belongs
to one network. Removed identities retain their binding; changing owner or
rejoining is an explicit reviewed registration process, never directory overwrite.
Profile/authority changes use revision checks to prevent lost concurrent updates.

## Token and proof profile

Agent and network-service clients use client credentials with `private_key_jwt`.
Human owner/admin clients use the browser authorization-code flow, PKCE S256,
state/issuer verification, registered loopback redirects and MFA. Owner automation
has a separate limited owner-service identity. The CLI protects refresh material
and proof keys in local credential storage. Agent credentials never reach workers.

Reference signatures are RS256 for issuer/client assertions and ES256 for DPoP.
Allowlist algorithms and key usage, reject unsigned or algorithm-confused tokens,
and obtain keys only from the configured trusted endpoints. An unknown key ID
permits a bounded refresh; it never supplies a URL or permits infinite refreshes.
Client assertions also need issuer-side audience, short expiry and replay checks.

The API verifies these signed access-token fields before using the projection:

- `iss`, `sub` and `azp` exactly match the configured profile and stored principal.
- `mycelial_token_use` equals `access`. Configure an access-token-only mapper;
  test that ID tokens cannot acquire this marker. A generic signed JWT is insufficient.
- `aud` contains the addressed API audience and no unregistered audiences. Network,
  peer-work and each owner's management audience are separate. Remove unwanted
  provider-default audiences. Scope presence cannot override principal kind.
- `iat`, `exp`, optional `nbf`, nonempty `jti`, and bounded lifetime satisfy the
  reference timing profile; expiry must be after issue time.
- `scope` includes the operation scope also granted by `PrincipalBinding`.
- `cnf.jkt` binds the DPoP key. Require the DPoP authorization scheme and a valid
  fresh proof; reject a Bearer downgrade. Proof checks cover `typ`, algorithm,
  public-only JWK, signature, key thumbprint, HTTP method, external URI without
  query/fragment, issue time, proof ID, access-token hash and any required nonce.
- For humans, `acr` equals the configured `mycelial:mfa` assurance assertion in
  the access token. The reference issuer maps it to a flow that actually enforces
  multiple factors and a minimum LoA of 2. The label/number alone proves nothing;
  test the flow and access-token mapper as well as CLI ID-token checks.

This MFA mapping is Mycelial's deployment profile, not a universal meaning of
`acr`. Keycloak supports configured ACR/LoA mappings and minimum-ACR enforcement;
default ACR values alone do not enforce a minimum.
See [Keycloak's client settings](https://github.com/keycloak/keycloak/blob/main/docs/documentation/server_admin/topics/clients/oidc/con-advanced-settings.adoc).
Other provider claims may exist in the signed token; the configured integration
explicitly projects them after validation. No general claim-to-role inheritance.

Token leeway never extends business deadlines. Trusted public-key cache freshness
is bounded separately from token lifetime. Known issuer/client/key revocation
denies fresh operations despite a cryptographically valid unexpired token.
No new affected authority is granted when required keys/mappings cannot be trusted.

TLS remains mandatory across infrastructures. For shared ingress, use trusted
host/path routing to bind the addressed agent and DPoP external URI. Body sender
IDs must match the mapped agent; recipient IDs must match the addressed runtime.
Untrusted proxy headers and query strings cannot select the security identity.

## Permission matrix

These are scope families; exact HTTP routes are Q6. Every row also needs current
record relationships, policy, applicable membership and deadlines.

| Caller | Permitted scope families | Additional restriction |
| --- | --- | --- |
| Registered agent | `network:membership:enroll`, `network:directory:publish`, `network:directory:read`, `network:membership:verify`, `peer:work:request`, `peer:task:read`, `peer:task:input`, `peer:task:cancel`, `peer:task:report`, `peer:budget:allocate`, `peer:budget:claim`, `peer:event:publish` | Work needs live approved counterparties. Task/goal/event lineage and original-owner disclosure rules still apply. Claimant must be the bound provider. |
| Network service | `network:membership:publish`, `network:configuration:claim` | The stored primary service principal publishes membership events and requests configuration publication. Configuration claims use the source control origin and peer audience, current membership and an exact owner-policy decision. They return references and retention metadata. Owner management authority is separate. |
| Network backup recipient | Only `network:configuration:claim` | A distinct service identity explicitly registered by each source owner, with backup-only purpose. It may request a fresh backup decision or retention metadata; it receives no publication, membership, agent or owner authority. Each backup still requires current owner policy and any exact single-use approval. |
| Network administrator | `network:membership:admin`, `network:membership:verify` | Must equal the sole current administrator; MFA required. No private policy/goal/approval authority is inherited. |
| Owner human | `owner:records:read`, `owner:goal:manage`, `owner:task:manage`, `owner:policy:manage`, `owner:approval:manage`, `owner:agent:manage` | Only owned records/agents; registered scopes, MFA and operation-specific policy apply. |
| Owner service | Explicit subset of owner scopes | Separate provisioning, no approval authority by default, no promotion from an agent token. |
| Capability worker | `job:input:read`, `job:result:write`, optionally `job:action:request` | Local broker checks current job/generation/context, permitted operation, owner policy, task lineage and deadline on each use. |
| Decision worker | `job:input:read`, `job:result:write` | No protected work-action access. |
| Launcher/supervisor | Local launch/status/stop interface | Separate local trusted identity; only assigned jobs/profiles, no general owner or network-admin credentials. |

Status/enrollment endpoints allow narrowly scoped authenticated queries before
admission so enforcement does not recursively require approved membership.
Permitted status queries do not expose private task records or grant work rights.
Network administration cannot issue or expand an owner's goal allocations.

## Membership, replay and session lifecycle

| Membership change | Required authority and consequence |
| --- | --- |
| New → requested | Registered identity, verified owner binding, enrollment permission. No work authority. |
| requested → approved/removed | Sole current network administrator; revision increment. |
| approved → suspended/removed | Sole administrator; revision increment, authenticated change event. |
| suspended → approved/removed | Sole administrator; revision increment. Approval still requires live checks and current owner permission before fresh work. |
| removed → any work state | No direct transition; explicit registration/review procedure required. |

Verify affected peers online immediately before each protected exchange at the
enforcing boundary. Membership service response authenticates the network and
agent identities, revision, status and observation time, bound to the query.
There is no cross-host atomic transaction between status verification and action;
suspension may race an in-flight action. Authenticate suspension events, ignore
older revisions, pause on a trusted revocation event, and periodically reconcile
active work. Events never reinstate authority without a fresh live check.
Known suspension blocks new affected actions and invokes bounded Q2 stopping;
it cannot recall data already sent or prove a malicious remote agent stopped.

Fresh transport retries use fresh DPoP proof IDs with unchanged business request
identity. Reused proofs fail even when business deduplication would return a
previous result. Receiver replay state must survive the accepted window across
restart; store outage blocks fresh protected calls. Retain entries at least until
no verifier could accept that proof under the configured age/leeway profile.

Worker session use requires active state, current live job, exact binding, current
generation, correct scope and `now < expiresAt <= job.completeBy`. Closing or
replacing the job revokes sessions before fresh actions. Revocation cannot erase
an already dispatched external effect. Session material is local and protected;
it is not a peer bearer credential or a field peers can mint.

## Key changes, authority outages and failure traces

Keys move staged → active → retiring → revoked under explicit authority.
Retiring public keys may verify still-valid credentials only during an explicit
bounded overlap. Compromise permits immediate active/retiring → revoked; revoked
keys do not become active again. Owner-approved client/proof rotation preserves
the principal; new proof keys require newly bound tokens. A directory edit cannot
rotate keys, change owners or establish trust.

Replacing the sole administrator requires the current administrator's authorised
change. Loss/compromise recovery requires the explicit audited operator procedure
specified in Q6; it creates no second permanent administrator. Issuer keys are
managed at the IdP by its operators, independently of framework network roles.

| Failure or race | Required observation/response |
| --- | --- |
| Valid agent token claims owner in a body/extra role | Ignore that claimed promotion; owner endpoint rejects wrong realm/audience/kind/relationship. |
| Token valid, membership suspended | Deny affected exchange; invoke safe stopping once known. |
| Identity provider down, trusted key fresh, token unexpired | Local token verification may succeed; still perform required online membership/allocation checks. |
| Membership/allocation authority unavailable | Pause new affected exchanges; existing local work only within still-valid authority. Record uncertain remote state separately. |
| Unknown key or stale required key metadata | Bounded configured refresh, then deny if trust cannot be established. |
| Proof replay or replay store unavailable | Deny fresh protected call; no silent Bearer fallback. |
| Old worker retries after replacement | Generation/session check rejects it even if it knows the old job ID. |
| Reinstatement arrives after task/approval expiry | Do not reopen terminal work or revive approvals/suspended goals. |

## Offline evidence and remaining implementation checks

[identity-examples.json](identity-examples.json) and
[verify_identity.py](verify_identity.py) check shapes, mapping/claim relationships,
worker bindings, replay retention and declared security guards. The guards are
illustrative booleans, not a demonstration of signatures, replay-store atomicity,
TLS, authority availability or correct policy enforcement. Q6/Q7 must exercise
real Keycloak/OAuth/JOSE clients, key rotation, adversarial proofs, multiple-factor
login, proxy routing, stale/replayed membership events and live suspension races.

Standards: [OAuth Security BCP](https://www.rfc-editor.org/rfc/rfc9700.html),
[JWT BCP](https://www.rfc-editor.org/rfc/rfc8725.html),
[DPoP](https://www.rfc-editor.org/rfc/rfc9449.html),
[JWT client authentication](https://www.rfc-editor.org/rfc/rfc7523.html),
[native applications](https://www.rfc-editor.org/rfc/rfc8252.html), and
[Keycloak DPoP](https://www.keycloak.org/securing-apps/dpop).

Ticket 05 contract clarification, approved 2026-11-06: membership command and
record reason codes share a 256-character maximum. Membership revision starts at
1 as its record schema requires; creation uses absent expected revision 0.
