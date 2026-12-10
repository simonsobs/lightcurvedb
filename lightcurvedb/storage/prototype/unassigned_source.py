from typing import Literal, Protocol
from uuid import UUID

from lightcurvedb.models import Source
from lightcurvedb.models.review import (
    CandidateDecisionCommand,
    CandidateMerge,
    CandidateMergeCommand,
    CandidateReviewDecision,
)


class ProvidesUnassignedSourceStorage(Protocol):
    async def setup(self) -> None:
        """
        Set up the unassigned source storage system.
        """

    async def get(self, source_id: UUID) -> Source:
        """
        Retrieve an unassigned source by ID.
        """
        ...

    async def replace(self, source: Source) -> None:
        """
        Replace the review fields on an existing candidate.

        A source without a review status raises ValueError. Use delete to clear
        the review.
        """
        ...

    async def merge(self, command: CandidateMergeCommand) -> CandidateMerge:
        """
        Merge one unmatched source into another unmatched source.
        """
        ...

    async def decide(
        self, command: CandidateDecisionCommand
    ) -> CandidateReviewDecision:
        """
        Record one terminal decision for an unmatched source.
        """
        ...

    async def get_all(
        self,
        status: Literal["unmatched", "merged", "external_match", "novel", "noise"]
        | None = None,
    ) -> list[Source]:
        """
        Retrieve all unassigned sources, optionally filtered by status.
        """
        ...

    async def get_in_radius(
        self,
        *,
        ra: float,
        dec: float,
        radius_arcmin: float,
        status: Literal["unmatched", "merged", "external_match", "novel", "noise"]
        | None = None,
    ) -> list[Source]:
        """Retrieve sources within an ICRS great-circle radius."""
        ...

    async def delete(self, source_id: UUID) -> None:
        """
        Clear a source's review history while preserving its identity and observations.
        """
        ...
