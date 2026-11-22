"""Closed source facts for the remaining broker action transitions."""

from __future__ import annotations

from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mycelial.services.recovery_action_change_base import (
    ActionChangePlanBase,
    ActionClock,
    ActionDigest,
    ActionSubjectId,
    action_clock,
)

BrokerActionOperation = Literal[
    "broker_proposed", "outcome_unclaimed", "outcome_legacy", "effect_reconciled"
]


class BrokerProposalFacts(BaseModel):
    """Bind the original operation data and applicable authority without their contents."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    parametersSha256: ActionDigest
    adapterSha256: ActionDigest
    policyActivationId: ActionSubjectId
    policyRevision: int = Field(ge=1, le=2**53 - 1)
    policySha256: ActionDigest
    approvalId: ActionSubjectId | None
    completeBy: ActionClock


class BrokerObservationFacts(BaseModel):
    """Retain a finite receipt classification and any original spent claim."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    receiptId: ActionSubjectId
    outcome: Literal["succeeded", "failed", "unknown"]
    effectState: Literal["confirmed_applied", "confirmed_not_applied", "unknown"]
    responseStatus: int | None = Field(default=None, ge=100, le=599)
    claimId: ActionSubjectId | None = None
    claimedAt: ActionClock | None = None
    claimRecordHash: ActionDigest | None = None
    adapterSha256: ActionDigest | None = None
    parametersSha256: ActionDigest | None = None
    receiptSha256: ActionDigest | None = None


class BrokerActionChangePlan(ActionChangePlanBase):
    """Capture exact broker identities without parameters, private evidence or response bytes."""

    family: Literal["broker_actions"] = "broker_actions"
    operation: BrokerActionOperation
    jobId: ActionSubjectId
    taskId: ActionSubjectId
    operationId: ActionSubjectId
    generation: int = Field(ge=1, le=2**53 - 1)
    actionKeySha256: ActionDigest
    bodySha256: ActionDigest
    proposal: BrokerProposalFacts | None = None
    observation: BrokerObservationFacts | None = None

    def retry_binding(self) -> dict[str, Any]:
        """Permit the proposal to reconstruct its digest at the first signed clock."""
        binding = super().retry_binding()
        if self.operation == "broker_proposed":
            del binding["bodySha256"]
        return binding

    @model_validator(mode="after")
    def validate_broker_change(self) -> Self:
        """Separate transport outcomes from authoritative effect evidence."""
        if self.occurredAt is None or self.revision != 0:
            raise ValueError("broker_change_invalid_clock_or_revision")
        observed_at = action_clock(self.occurredAt)
        if self.operation == "broker_proposed":
            if (
                self.proposal is None
                or self.observation is not None
                or self.beforeSha256 is not None
                or observed_at >= action_clock(self.proposal.completeBy)
            ):
                raise ValueError("broker_proposal_invalid")
            return self

        observation = self.observation
        if observation is None or self.proposal is not None or self.beforeSha256 is None:
            raise ValueError("broker_observation_invalid")
        if (observation.claimId is None) != (observation.claimedAt is None) or (
            observation.claimedAt is not None and action_clock(observation.claimedAt) > observed_at
        ):
            raise ValueError("broker_observation_invalid_claim")

        if self.operation == "effect_reconciled":
            if (
                observation.claimId is None
                or observation.effectState == "unknown"
                or observation.responseStatus is not None
                or observation.receiptSha256 is None
                or observation.adapterSha256 is None
                or observation.parametersSha256 is None
                or ((observation.claimId == self.subjectId) != bool(observation.claimRecordHash))
            ):
                raise ValueError("broker_effect_reconciliation_invalid")
            return self

        if (
            any(
                value is not None
                for value in (
                    observation.claimRecordHash,
                    observation.adapterSha256,
                    observation.parametersSha256,
                )
            )
            or observation.effectState == "confirmed_applied"
        ):
            raise ValueError("broker_transport_observation_invalid")
        if observation.effectState == "confirmed_not_applied" and (
            observation.outcome != "failed" or observation.responseStatus is not None
        ):
            raise ValueError("broker_transport_observation_invalid")
        if self.operation == "outcome_unclaimed":
            if (
                observation.claimId is not None
                or observation.effectState != "confirmed_not_applied"
            ):
                raise ValueError("broker_unclaimed_observation_invalid")
        elif observation.claimId is None or observation.claimId == self.subjectId:
            raise ValueError("broker_legacy_observation_invalid")
        return self
