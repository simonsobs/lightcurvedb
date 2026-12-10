"""
Commands and results for unassigned-source review actions.
"""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

ReviewOutcome = Literal["external_match", "novel", "noise"]


class ExternalMatchEvidence(BaseModel):
    """
    Server-validated catalogue evidence retained with an accepted decision.
    """

    identifier: str
    object_type: str | None = None
    ra: float | None = None
    dec: float | None = None
    separation_arcmin: float | None = Field(default=None, ge=0)
    queried_at: datetime


class CandidateDecisionCommand(BaseModel):
    """
    The input for one terminal candidate decision.
    """

    source_id: UUID
    expected_version: int = Field(ge=1)
    outcome: ReviewOutcome
    reviewer: str = Field(min_length=1, max_length=256)
    external_evidence: ExternalMatchEvidence | None = None
    novel_name: str | None = Field(default=None, min_length=1, max_length=256)
    queue_historical_extraction: bool = False

    @model_validator(mode="after")
    def validate_outcome(self) -> "CandidateDecisionCommand":
        if self.queue_historical_extraction and self.outcome != "novel":
            raise ValueError("Historical extraction requires a novel source decision")

        if self.outcome == "external_match":
            if self.external_evidence is None:
                raise ValueError("External matches require catalogue evidence")

            if self.novel_name is not None:
                raise ValueError("External matches cannot include a novel source name")

        elif self.outcome == "novel":
            if self.external_evidence is not None:
                raise ValueError("Novel decisions cannot include catalogue evidence")

            if self.novel_name is None:
                raise ValueError("Novel decisions require a source name")

        elif self.external_evidence is not None or self.novel_name is not None:
            raise ValueError("Noise decisions cannot include source data")

        return self


class CandidateReviewDecision(BaseModel):
    """
    The completed decision for the original source.
    """

    source_id: UUID
    outcome: ReviewOutcome
    historical_extraction_id: UUID | None = None

    @model_serializer(mode="wrap")
    def serialize_decision(self, handler: SerializerFunctionWrapHandler):
        data = handler(self)
        if self.historical_extraction_id is None:
            data.pop("historical_extraction_id", None)
        return data


class CandidateMergeCommand(BaseModel):
    """
    The input for reparenting one candidate into another.
    """

    source_id: UUID
    target_source_id: UUID
    expected_version: int = Field(ge=1)
    reviewer: str = Field(min_length=1, max_length=256)
    reason: str | None = Field(default=None, max_length=2_000)


class CandidateMerge(BaseModel):
    """
    The completed candidate merge.
    """

    source_id: UUID
    target_source_id: UUID


def decision_metadata(
    command: CandidateDecisionCommand, *, historical_extraction_id: UUID | None = None
) -> dict[str, Any] | None:
    """
    Serialize catalog evidence or the historical extraction ID.
    """
    if command.external_evidence is not None:
        return {"external_evidence": command.external_evidence.model_dump(mode="json")}
    if historical_extraction_id is not None:
        return {"historical_extraction_id": str(historical_extraction_id)}
    return None
