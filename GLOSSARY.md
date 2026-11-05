# Multi-agent collaboration

The framework concerns autonomous participants collaborating across ownership and infrastructure boundaries.

## Language

**Agent**:
An autonomous software participant with capabilities, goals, knowledge, and rules, acting within authority granted by its owner and belonging to one network while participating. An agent may use programmed behaviour, language-model reasoning, or a combination.
_Avoid_: Treating agent as synonymous with language model.

**Owner**:
The person or organisation that controls an agent's data, policies, and authority. One owner may control multiple agents across different networks.
_Avoid_: Using agent to refer to its owner.

**Capability**:
A service or operation an agent can offer to other participants.

**Goal**:
A desired outcome with owner-approved satisfaction criteria and optional terminal-failure conditions, pursued subject to constraints and owner policies. Initial framework goals are structured and defined by developers.

**Finite goal**:
A goal that finishes when its declared satisfaction criteria pass.

**Standing goal**:
An ongoing objective that remains active, observes changes, and initiates work as needed until suspended or withdrawn, while reporting whether its desired state is currently satisfied. One standing goal can generate multiple tasks over time.

**Blocked goal**:
A goal unable to make progress because of a temporary obstacle, retaining a reason and state for reassessment within its deadline and work limits. It can resume automatically when the obstacle clears and current checks pass.

**Suspended goal**:
A goal deliberately paused until an authorised owner explicitly resumes it, stopping dispatch of new steps while valid already accepted work may finish. Automatic recovery from a temporary obstacle does not resume a suspended goal.

**Plan**:
A proposed set of steps and dependencies for achieving a goal. A plan does not itself grant permission to execute its steps or share data.

**Planning method**:
A reusable, owner-approved approach available to an agent for pursuing or decomposing a goal. It is distinct from a particular plan produced for a particular goal instance.

**Capability contract**:
The advertised definition of a capability, including its identity, accepted inputs, successful outputs, supported constraints, retry safety, description, and update timestamp.

**Retry safety**:
The declared consequences and conditions of repeating a capability's work. It is separate from the owner's permission to attempt a retry.

**Network**:
A group of approved agents within which participants can discover capabilities and form collaborations. A network can include agents controlled by different owners on separate infrastructure.

**Network administrator**:
The authority responsible for approving, suspending, and removing agents in a network. Membership authority is separate from an owner's control over its agents' data, policies, and actions.

**Suspension**:
Withdrawal of an agent's permission to participate in its network, applying to active collaborations as well as new requests. Compliant participants block further affected operations once the suspension is known and preserve records for investigation and recovery.

**Directory**:
A network's registry of approved agents, their advertised capabilities, and contact information, used by participants to discover potential collaborators.

**Collaboration**:
An accepted arrangement between participants to carry out work, with responsibilities that each participant controls whether to accept.

**Delegation**:
An agent involving another participant to perform part of work it has accepted. Delegation remains subject to the relevant owners' policies and permissions.

**Performance record**:
Evidence of a participant's observed task outcomes within a particular capability and contract context. It can inform collaborator selection without granting authority or establishing universal trustworthiness.

**Knowledge store**:
An agent-scoped collection of persistent observations with source and timestamp information, controlled by the agent's owner. Recorded observations are distinct from the authoritative state of external systems.

**Validation outcome**:
The result of a requester-trusted check of a capability's output, separate from the provider's execution status. An unverified outcome records the absence of a suitable correctness check without asserting success or failure.

**Policy**:
An owner's rules defining what its agents may accept, share, and execute autonomously, and when approval is required.

**Approval**:
An owner's operation-specific, time-limited permission for a proposed action, bound to its task, relevant data or parameters, and recipient. Reusable permission must be defined explicitly in owner policy.
