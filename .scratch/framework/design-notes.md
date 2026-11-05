# Framework design notes

Updated: 2026-11-05

This appendix preserves research, rationale, and candidate engineering controls from discovery. The [product specification](spec.md) is the source of agreed requirements. Proposals here do not silently become implementation requirements or resolve the open decisions in that specification.

## Language and performance rationale

Rationale and trade-offs:

- Python is a strong fit for developer-authored capabilities, planning methods, validators, automation, and optional AI integration. Its existing automated-planning ecosystem includes Unified Planning; this observation does not select that dependency or its planning algorithms.
- TypeScript is a strong alternative when the primary audience is web/full-stack developers or shared client/server types are central. Node supports asynchronous coordination, but CPU-intensive handlers and planning must not block its event loop.
- Go is a strong option for compiled network services and concurrent execution. It is a candidate if measured service throughput, CPU work, memory, or deployment constraints justify a different implementation; language choice alone does not establish capacity or planning scalability.
- GitHub's 2026 Octoverse ranks TypeScript first and Python second by contributors and includes Go among its top languages. These are platform-specific activity measures, not forecasts of adoption for this framework.
- Coordination often waits on network or storage, while planning search, validation, serialization, and user capabilities can consume CPU. A Python design should keep blocking or CPU-intensive work off the coordination loop and use bounded worker processes, native solvers, or external workers as appropriate. Process pools provide CPU concurrency, not a security sandbox by themselves.
- Benchmark representative planning, event, persistence, and task-dispatch workloads before promising performance or adopting a second implementation language. Preserve replaceable interfaces without committing to a future rewrite.

Sources checked: [GitHub Octoverse 2026](https://github.blog/news-insights/octoverse/octoverse-commits-pushes-reach-new-highs-in-2026-as-developers-build-with-agents/), [Python asyncio](https://docs.python.org/3/library/asyncio.html), [Python event-loop executors](https://docs.python.org/3/library/asyncio-eventloop.html#executing-code-in-thread-or-process-pools), [Node event-loop guidance](https://nodejs.org/learn/asynchronous-work/dont-block-the-event-loop), [Go concurrency](https://go.dev/doc/effective_go#concurrency), and [Unified Planning documentation](https://unified-planning.readthedocs.io/en/latest/).

## Persistence background

PostgreSQL is the selected initial backend. It does not make a remote external effect atomic with its local task record. SQLite is not an initial backend requirement.

[PostgreSQL concurrency](https://www.postgresql.org/docs/current/mvcc-intro.html), [transactions](https://www.postgresql.org/docs/current/tutorial-transactions.html), [SQLite deployment guidance](https://www.sqlite.org/whentouse.html), and [SQLite write concurrency](https://www.sqlite.org/wal.html#concurrency).

## Planning background and larger-domain probes

The agreed default is hierarchical, method-based planning. Incident response and warehouse inventory are design probes, not promised domain integrations. Incident response exposes evolving evidence, parallel investigation, authorised changes, recovery checks, and escalation. Inventory exposes standing objectives, event handling, resource conflicts, reservations, and authoritative-system integration. Domain methods and correct external APIs remain application responsibilities.

A supported goal requires planning knowledge beyond capability names and schemas. Hierarchical decomposition, monitoring, and bounded replanning do not establish global optimality, production capacity, or hard real-time control.

[SHOP project](https://www.cs.umd.edu/projects/shop/description.html), [AIMA planning](https://aima.cs.berkeley.edu/newchap11.pdf), [Integrated Planning and Acting](https://www.cs.umd.edu/~nau/papers/nau2013integrated.pdf), [Automated Planning and Acting](https://projects.laas.fr/planning/apa/APAbook.pdf), [ReAct](https://react-lm.github.io/), and [NIST incident-response guidance](https://csrc.nist.gov/pubs/sp/800/61/r3/final).

## Reputation: threats and candidate safeguards

### Design assessment

Reputation can help estimate expected performance from previous interactions, but it is not proof of honest intent, future correctness, or permission to access resources. Its role would be ranking otherwise eligible candidates after membership, contract compatibility, owner permission, and task constraints have been checked. High reputation must not override these checks or relax execution isolation.

Threats to evaluate include fabricated or trivial task farming; collusion and fake positive ratings; malicious negative feedback; many identities controlled by the same owner; identity replacement to discard poor history; selective service for easy tasks or influential reviewers; and building a good history before misbehaving on valuable work. Language-model agents may also exploit a scoring objective if their incentives encourage it; this is a risk to test, not an assumption that every agent will autonomously seek a higher score.

### Proposed approach

- Begin with a performance record backed by attributable task events and observations rather than an agent-supplied overall score. Distinguish provider-reported completion, requester acknowledgement, schema validation, and application-specific result validation; none alone universally proves semantic correctness.
- Keep performance evidence specific to a capability and compatible contract context. A record in one capability must not automatically establish reliability in another. Preserve the relationship to prior versions without treating a changed capability as either a clean slate or automatically equivalent.
- Preserve sample size, observation dates, recency, and evidence provenance alongside metrics. New or sparsely observed participants have insufficient evidence, not a fabricated positive or negative rating.
- Separate execution reliability, timeliness, validated result quality, and security incident evidence. Define what is observable and who can attest to it; disputes and unknown outcomes need explicit treatment.
- Do not automatically penalise policy-compliant declines, owner cancellations, or failures not attributable to the provider. Context matters; success percentages alone can reward selective acceptance of easy work.
- Tie any score contributions to identifiable task records with duplicate detection and authenticated reporters. Signed acknowledgements establish attribution, not truth; two colluding participants can produce authentic records of misleading interactions.
- Use approved owner identities to detect related agents, constrain the influence of same-owner and repeatedly paired interactions, and review re-registration. Multiple legitimate agents per owner remain supported. Admission and owner linkage reduce some identity attacks but cannot eliminate collusion across owners.
- Keep scoring in an accountable component controlled by the network operator, or let owners compute local selection assessments from permitted evidence. Participants must not be able to overwrite the scores others use to evaluate them. Shared evidence collection must respect the data-sharing and visibility policies already agreed.
- If exposed as a scalar score, retain its component evidence, confidence, and scoring-method version. Evaluate concentration and lack of opportunities for newcomers rather than always selecting the highest historical score.
- Treat security incidents through blocking, investigation, and revocation independently of performance ranking. A large history of successful tasks must not compensate for an active security restriction.

Agreed starting point: collect suitable task-performance evidence and make any reputation-based ranking optional and replaceable. Evaluate a shared reputation service later, after agreeing on evidence, governance, privacy, and attack-resistance requirements. Test adversarial scenarios and state the tested limits; do not claim the score is impossible to manipulate.

### Research consulted

- [Douceur, The Sybil Attack](https://www.microsoft.com/en-us/research/publication/the-sybil-attack/)
- [Yao, Ruohomaa, and Xu, Addressing Common Vulnerabilities of Reputation Systems for Electronic Commerce](https://www.scielo.cl/scielo.php?pid=S0718-18762012000100002&script=sci_arttext)
- [Wang, Quantifying and Improving the Robustness of Trust Systems](https://www.ijcai.org/Proceedings/15/Papers/650.pdf)
- [Google DeepMind, Specification gaming: the flip side of AI ingenuity](https://deepmind.google/blog/specification-gaming-the-flip-side-of-ai-ingenuity/)

## Authentication engineering to resolve

Identity-provider integration and Keycloak as reference are agreed. Exact flows, token profiles, scopes, issuer configuration, identity bindings, and key lifecycle are unresolved. Use maintained implementations and current OAuth guidance. Asymmetric client authentication, token replay protection, and intended-audience restriction are candidates to evaluate in the security design. Credentials must stay outside model context and general knowledge.

[OAuth Security BCP](https://www.rfc-editor.org/rfc/rfc9700.html), [Keycloak service accounts](https://www.keycloak.org/docs/latest/server_admin/index.html#_service_accounts), and [OWASP service authentication](https://cheatsheetseries.owasp.org/cheatsheets/Microservices_Security_Cheat_Sheet.html).

## Security mechanisms requiring design review

### Proposed first-version controls

1. Authenticate agent identity and current network membership at discovery and protected agent APIs. Authorize each operation and task/result access independently; knowing a task ID does not grant access. Protect administrator operations separately. Credential issuance, expiry, rotation, revocation, and revocation propagation bounds need definition.
2. Default to denying ungranted access. Bind permissions and approvals to the relevant owner, operation, resource, and recipient; enforce them outside agent reasoning and language models. Missing or unverifiable required authority must not grant access.
3. Keep remote collaboration as requests to locally installed, owner-authorised capabilities. Peer messages and results must not automatically install dependencies, execute received code, grant shell access, or access host files and credentials. Any future arbitrary-code execution capability needs a separate explicit design and isolation model.
4. Treat requests, responses, files, capability descriptions, and retrieved material as untrusted. Validate schemas and supported types, bound payload sizes and parsing work, avoid executable deserialization, and process risky formats with restricted permissions and appropriate isolation. File scanning can supplement these controls but is not a complete guarantee.
5. Limit per-agent request rates, concurrent tasks, queues, execution time, storage, and resource use. Bound retries and delegation depth, fan-out, and total work so one request cannot create an unbounded cascade. Protect directory and admission endpoints as well as execution endpoints; owners also need infrastructure-level traffic protection.
6. Constrain outbound destinations and data access. Validate directory endpoints, data references, redirects, and resolved addresses against owner-approved destinations, including connection-time checks against destination changes. Local/private endpoints require explicit permission rather than a global prohibition, because local deployment is supported. Prevent peer-provided URLs from becoming a route into unrelated internal services or infrastructure metadata endpoints.
7. Agreed data-sharing rule: delegation grants no automatic permission to forward task data. The original owner's policy must explicitly permit disclosure to each additional recipient; otherwise owner approval is required before sharing. Proposed implementation controls must enforce this rule alongside each receiving owner's policy and the originating owner's purpose and authority limits. A delegated task cannot automatically inherit broader credentials or grant itself more authority. Protocol checks cannot force a malicious remote host to honour this rule after it has received data.
8. Record security-relevant identity, task, policy, and delegation events without secrets or unnecessary task content. Provide local blocking and administrator suspension/removal, with a defined revocation propagation bound; hiding an agent in the directory alone is insufficient to stop direct API requests.
9. For language-model agents, treat peer content and outputs as untrusted data. Enforce tool and data permissions in execution code independently of model instructions or content filters. Protect memory and stored knowledge from cross-owner contamination and unauthorised changes.

### Proposed security validation

Before claiming readiness for independently owned deployments, verify that unapproved, revoked, and impersonated agents cannot access protected operations; unrelated agents cannot retrieve task results; malformed or executable payloads do not trigger execution; forbidden destinations and redirects are blocked; load, retries, and delegation remain bounded; and peer text cannot grant additional tool or data authority. Define the tested deployment profile and residual risks rather than claiming universal attack prevention.

### Guidance consulted

- [NIST SP 800-207: Zero Trust Architecture](https://www.nist.gov/publications/zero-trust-architecture)
- [OWASP Microservices Security](https://cheatsheetseries.owasp.org/cheatsheets/Microservices_Security_Cheat_Sheet.html)
- [OWASP REST Security](https://cheatsheetseries.owasp.org/cheatsheets/REST_Security_Cheat_Sheet.html)
- [OWASP File Upload Security](https://cheatsheetseries.owasp.org/cheatsheets/File_Upload_Cheat_Sheet.html)
- [OWASP SSRF Prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html)
- [OWASP AI Agent Security](https://cheatsheetseries.owasp.org/cheatsheets/AI_Agent_Security_Cheat_Sheet.html)
- [OWASP LLM Prompt Injection Prevention](https://cheatsheetseries.owasp.org/cheatsheets/LLM_Prompt_Injection_Prevention_Cheat_Sheet.html)
