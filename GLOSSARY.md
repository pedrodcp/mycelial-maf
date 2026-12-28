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
A goal whose pursuit ends in achievement, failure, cancellation, or expiry. Achievement requires its declared satisfaction criteria to pass.

**Expired goal**:
A finite goal whose deadline was reached without confirmed achievement. This terminal goal outcome does not establish whether its tasks have stopped.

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

**Work budget**:
Owner-defined limits on the work a goal can create, including separate allowances for work requests and plan-revision attempts.

**Work-request allowance**:
A goal's total allowance for new work requests, shared across its delegated work. It is distinct from the number of tasks allowed to run at once.

**Plan-revision allowance**:
A goal's limit on attempts to revise its plan.

**Capability contract**:
The advertised definition of a capability, including its identity, accepted inputs, successful outputs, supported constraints, retry safety, description, and update timestamp.

**Configuration reference**:
The immutable identity of an owner-registered definition. Possession of a reference grants no permission to publish, retain, or back up its content.

**Configuration claim**:
An original owner's current decision about one exact configuration copy to a named network service, for publication or backup. A retained decision is evidence about that copy and does not authorise another copy.

**Network backup recipient**:
A separate network service identity registered by the source owner to request backup permission and retention metadata. Registration itself grants no permission to copy content.

**Original retention bound**:
The latest permitted deletion time established when the original authority first collects content. Subsequent collection, retries, policy increases, and backups cannot extend it.

**Retry safety**:
The declared consequences and conditions of repeating a capability's work. It is separate from the owner's permission to attempt a retry.

**Network**:
A group of approved agents within which participants can discover capabilities and form collaborations. A network can include agents controlled by different owners on separate infrastructure.

**Network administrator**:
The authority responsible for approving, suspending, and removing agents in a network. Membership authority is separate from an owner's control over its agents' data, policies, and actions.

**Principal**:
A registered human or service identity whose permitted role and relationships are explicitly established. Identifying a principal does not itself grant permission to act.

**Membership**:
An agent's recorded relationship with its network, including whether participation is requested, approved, suspended, or removed. An identity credential does not itself establish approved membership.

**Worker session**:
Temporary authority granted to one worker for its current job. It ends when the job's authority expires, is revoked, or is replaced.

**Suspension**:
Withdrawal of an agent's permission to participate in its network, applying to active collaborations as well as new requests. Compliant participants block further affected operations once the suspension is known and preserve records for investigation and recovery.

**Directory**:
A network's registry of approved agents, their advertised capabilities, and contact information, used by participants to discover potential collaborators.

**Collaboration**:
An accepted arrangement between participants to carry out work, with responsibilities that each participant controls whether to accept.

**Work request**:
A proposal asking a participant to perform work under stated terms. A request awaiting an acceptance decision is distinct from an accepted task.

**Acceptance deadline**:
The latest time at which a participant may accept a work request, distinct from the deadline for completing the work. Missing an acceptance reply does not establish that the request was never accepted.

**Task**:
An accepted unit of work carried out by a participant under its agreed capability contract and constraints. Its execution outcome remains distinct from the outcome of the goal it serves.

**Operation**:
The intended work that can be pursued through more than one work request or task attempt.

**Worker**:
An execution component given a bounded job and access only to the inputs and operations permitted for that job. It does not independently acquire the agent's authority.

**Checkpoint**:
Validated saved progress that can support safe continuation of a task without repeating completed work.

**Request-unit allocation**:
A charged unit of the original goal's work-request allowance, bound to one intended request. Allocation and provider acceptance are separate outcomes.

**Return reservation**:
A reserved place for a running task to return to pending work if it must safely pause.

**Expired task**:
A task whose applicable input-delivery or work-completion deadline was reached. Expiry does not by itself establish that execution or external effects stopped.

**Cancelled goal**:
A goal whose pursuit has been withdrawn by its authorised owner. The stopping outcomes of its unfinished tasks remain separate.

**Cancelled task**:
A task for which stopping or never-starting has been confirmed, including affected delegated work. Cancellation does not undo completed external effects.

**Pending task**:
Accepted work awaiting input, approval, or execution capacity before it can run.

**Ready task**:
A pending task whose required input, approvals, and other execution prerequisites are satisfied, awaiting execution capacity. Readiness does not preserve authority that is subsequently revoked.

**Running task**:
An accepted task currently executing work.

**Waiting for input**:
The state of an accepted task whose required input has not yet been received. Acceptance does not itself make the task ready to execute.

**Input-delivery deadline**:
The agreed latest time for receiving the required input of an accepted task. It is distinct from the acceptance deadline and the deadline for completing the work.

**Work-completion deadline**:
The agreed overall deadline of an accepted task, covering waiting as well as execution. Reaching it does not establish that unfinished execution has stopped.

**Request withdrawal**:
A requester's instruction to close a work request before acceptance. It is distinct from cancellation of an accepted task, and sending it alone does not confirm that no work started.

**Delegation**:
An agent involving another participant to perform part of work it has accepted. Delegation remains subject to the relevant owners' policies and permissions.

**Performance record**:
Evidence of a participant's observed task outcomes within a particular capability and contract context. It can inform collaborator selection without granting authority or establishing universal trustworthiness.

**Knowledge store**:
An agent-scoped collection of persistent observations with source and timestamp information, controlled by the agent's owner. Recorded observations are distinct from the authoritative state of external systems.

**Observation**:
Recorded evidence about a subject, with its source, context and time. Conflicting observations can coexist without either becoming an authoritative fact.

**Artifact**:
An identified item of retained content whose owner controls access, disclosure and lifetime. Knowing its reference does not grant permission to obtain it.

**Freshness**:
Whether evidence is recent enough for a particular decision. Evidence can remain available as history after it is no longer fresh enough for that use.

**Validation outcome**:
The result of a requester-trusted check of a capability's output, separate from the provider's execution status. An unverified outcome records the absence of a suitable correctness check without asserting success or failure.

**Policy**:
An owner's rules defining what its agents may accept, share, and execute autonomously, and when approval is required.

**Approval**:
An owner's single-use, time-limited permission for one proposed action, bound to its context, relevant data or parameters, recipient, and policy version. Reusable permission must be defined explicitly in owner policy.

**Allowance renewal**:
An explicitly authorised replenishment of a standing goal's available work allowance that preserves cumulative usage. It is distinct from freeing concurrency capacity or resuming a suspended goal.

**Capture relay**:
An agent's local, signed copy of one recorded change, kept until independent custody confirms that change and no open work needs the copy.

**Relay reclaim**:
The deletion of capture relays that custody confirms and nothing needs any more, with an exact refund of the storage they used. It never deletes the custody record.

**Tombstone**:
A small signed record that replaces all capture relays of closed work. It proves how the work ended and refuses any later change to it.
