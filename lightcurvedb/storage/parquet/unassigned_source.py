"""
Parquet implementation of unassigned source storage.
"""

from asyncio import to_thread
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from uuid import UUID

import pandas as pd
import pyarrow.compute as pc

from lightcurvedb.models import CandidateReviewConflictError, Source
from lightcurvedb.models.exceptions import (
    HistoricalExtractionUnavailableError,
    UnassignedSourceNotFoundException,
)
from lightcurvedb.models.flags import PhotometryAssignment
from lightcurvedb.models.review import (
    CandidateDecisionCommand,
    CandidateMerge,
    CandidateMergeCommand,
    CandidateReviewDecision,
    decision_metadata,
)
from lightcurvedb.models.source import REVIEW_FIELDS
from lightcurvedb.storage.parquet.observations import (
    move_pending,
    read_observations,
    write_observations,
)
from lightcurvedb.storage.parquet.source import source_row, sources_from_frame
from lightcurvedb.storage.parquet.table import read_frame, replace_parquet, save_rows
from lightcurvedb.storage.parquet.unassigned_flux import (
    PandasUnassignedFluxMeasurementStorage,
)
from lightcurvedb.storage.prototype.unassigned_source import (
    ProvidesUnassignedSourceStorage,
)
from lightcurvedb.storage.review_queries import review_sources_in_cone


def review_fields(source: Source) -> dict:
    """Encode the source's review fields."""
    row = source_row(source)
    return {field: row[field] for field in REVIEW_FIELDS}


class PandasUnassignedSourceStorage(ProvidesUnassignedSourceStorage):
    """
    Parquet storage for sources awaiting cross-match review.
    """

    def __init__(
        self,
        path: Path,
        *,
        fluxes: PandasUnassignedFluxMeasurementStorage,
    ):
        self.path = path
        self.fluxes = fluxes
        self.observation_directories = (
            fluxes.fluxes.base_path,
            fluxes.cutouts.base_path,
        )

    async def setup(self) -> None:
        """Candidate reviews use the file initialized by the source provider."""

    async def review_frame(self, source_id: UUID) -> pd.DataFrame:
        """Read a source with a candidate review, including after a decision."""
        frame = await read_frame(
            self.path,
            filters=(pc.field("source_id") == str(source_id))
            & pc.field("status").is_valid(),
        )
        if frame.empty:
            raise UnassignedSourceNotFoundException(
                f"Unassigned source {source_id} not found"
            )
        return frame

    async def get(self, source_id: UUID) -> Source:
        """
        Retrieve an unassigned source by ID.
        """
        return sources_from_frame(await self.review_frame(source_id))[0]

    async def replace(self, source: Source) -> None:
        """Replace the review fields on an existing candidate."""
        if source.status is None:
            raise ValueError("Replacing a review requires a review status")

        frame = await self.review_frame(source.source_id)
        row = frame.reset_index().to_dict("records")[0] | review_fields(source)
        await save_rows(self.path, [row], replace=True, atomic=True)

    async def unmatched(self, source_id: UUID, version: int | None = None) -> Source:
        """Load a candidate for review and check its expected version."""
        source = await self.get(source_id)
        if source.status != "unmatched":
            raise CandidateReviewConflictError("Only unmatched sources may be reviewed")
        if version is not None and source.version != version:
            raise CandidateReviewConflictError("Unassigned source review is stale")
        return source

    async def merge(self, command: CandidateMergeCommand) -> CandidateMerge:
        """Move the candidate's observations to the target and record the merge."""
        if command.source_id == command.target_source_id:
            raise CandidateReviewConflictError(
                "An unassigned source cannot be merged into itself"
            )

        source = await self.unmatched(command.source_id, command.expected_version)
        target = await self.unmatched(command.target_source_id)

        for directory in self.observation_directories:
            await move_pending(directory, source.source_id, target.source_id)

        source.status = "merged"
        source.version += 1
        source.reviewed_by = command.reviewer
        source.reviewed_at = datetime.now(UTC)
        source.review_metadata = {
            "target_source_id": str(target.source_id),
            "reason": command.reason,
        }
        await self.replace(source)

        target.first_seen = min(source.first_seen, target.first_seen)
        target.last_seen = max(source.last_seen, target.last_seen)
        target.version += 1
        await self.replace(target)

        return CandidateMerge(
            source_id=source.source_id,
            target_source_id=target.source_id,
        )

    async def decide(
        self, command: CandidateDecisionCommand
    ) -> CandidateReviewDecision:
        """Record the decision and assign accepted observations to a catalog source."""
        if command.queue_historical_extraction:
            raise HistoricalExtractionUnavailableError(
                "Queuing historical extraction requires a PostgreSQL or TimescaleDB backend"
            )

        source = await self.unmatched(command.source_id, command.expected_version)
        frame = await self.review_frame(source.source_id)
        row = frame.reset_index().to_dict("records")[0]

        if command.outcome == "noise":
            assignment = PhotometryAssignment.NOISE
        else:
            assignment = PhotometryAssignment.ASSIGNED
            row["name"] = command.novel_name or command.external_evidence.identifier

        for directory in self.observation_directories:
            path = directory / f"{source.source_id}.parquet"
            rows = await to_thread(read_observations, path)
            pending = [
                item
                for item in rows
                if item["assignment"] == PhotometryAssignment.UNASSIGNED
            ]
            if pending:
                for item in pending:
                    item["assignment"] = assignment
                await to_thread(write_observations, path, rows)

        source.status = command.outcome
        source.version += 1
        source.reviewed_by = command.reviewer
        source.reviewed_at = datetime.now(UTC)
        source.review_metadata = decision_metadata(command)
        await save_rows(
            self.path, [row | review_fields(source)], replace=True, atomic=True
        )

        return CandidateReviewDecision(
            source_id=source.source_id, outcome=command.outcome
        )

    async def get_all(
        self,
        status: Literal["unmatched", "merged", "external_match", "novel", "noise"]
        | None = None,
    ) -> list[Source]:
        """
        Retrieve all unassigned sources, optionally filtered by status.
        """
        state = pc.field("status")
        table = await read_frame(
            self.path, filters=state.is_valid() if status is None else state == status
        )
        return sources_from_frame(table.sort_values("last_seen", ascending=False))

    async def get_in_radius(
        self,
        *,
        ra: float,
        dec: float,
        radius_arcmin: float,
        status: Literal["unmatched", "merged", "external_match", "novel", "noise"]
        | None = None,
    ) -> list[Source]:
        """Filter the Parquet source table with great-circle separations."""
        return await review_sources_in_cone(
            await self.get_all(status=status), self.fluxes, ra, dec, radius_arcmin
        )

    async def delete(self, source_id: UUID) -> None:
        """
        Clear the source's review history.
        """
        table = await read_frame(self.path)
        key = str(source_id)
        if key not in table.index or pd.isna(table.at[key, "status"]):
            raise UnassignedSourceNotFoundException(
                f"Unassigned source {source_id} not found"
            )

        for field in REVIEW_FIELDS:
            table.at[key, field] = None

        await to_thread(replace_parquet, table, self.path, index=True)
