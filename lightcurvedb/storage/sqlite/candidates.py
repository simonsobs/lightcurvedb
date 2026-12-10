"""Candidate review operations against the local SQLite database."""

from datetime import UTC, datetime
from uuid import UUID

from lightcurvedb.models import (
    CandidateDecisionCommand,
    CandidateMerge,
    CandidateMergeCommand,
    CandidateReviewConflictError,
    CandidateReviewDecision,
    HistoricalExtractionUnavailableError,
    Source,
    UnassignedSourceNotFoundException,
)
from lightcurvedb.models.flags import PhotometryAssignment
from lightcurvedb.models.review import decision_metadata
from lightcurvedb.models.source import REVIEW_FIELDS
from lightcurvedb.storage.review_queries import review_sources_in_cone
from lightcurvedb.storage.sqlite.catalog_schema import SOURCE_CATALOG
from lightcurvedb.storage.sqlite.measurements import SQLiteUnassignedFluxStorage
from lightcurvedb.storage.sqlite.source import SQLiteSourceStorage
from lightcurvedb.storage.sqlite.table import SQLiteTable


class SQLiteUnassignedSourceStorage(SQLiteTable):
    table = "sources"
    model = Source
    not_found = UnassignedSourceNotFoundException
    json_columns = SQLiteSourceStorage.json_columns
    schema = SOURCE_CATALOG
    review_rows = "(SELECT * FROM sources WHERE status IS NOT NULL)"

    def __init__(
        self,
        sources: SQLiteSourceStorage,
        fluxes: SQLiteUnassignedFluxStorage,
    ):
        super().__init__(sources.connection)
        self.sources = sources
        self.fluxes = fluxes

    async def get(self, source_id: UUID) -> Source:
        return await self.one(source_id=source_id, relation=self.review_rows)

    async def get_all(self, status=None) -> list[Source]:
        clause = "ORDER BY last_seen DESC, source_id"
        values = ()
        if status is not None:
            clause = "WHERE status = ? " + clause
            values = (status,)
        return await self.select(clause, values, relation=self.review_rows)

    async def get_in_radius(
        self, *, ra: float, dec: float, radius_arcmin: float, status=None
    ) -> list[Source]:
        return await review_sources_in_cone(
            await self.get_all(status=status), self.fluxes, ra, dec, radius_arcmin
        )

    async def replace(self, source: Source) -> None:
        if source.status is None:
            raise ValueError("Replacing a review requires a review status")

        async with self.connection.transaction():
            await self.get(source.source_id)
            self.write_review(source)

    def write_review(self, source: Source) -> None:
        """Update the review columns within the caller's transaction."""
        self.sources.update_row(source, "source_id", columns=REVIEW_FIELDS)

    async def unmatched(self, source_id: UUID, version: int | None = None) -> Source:
        """Load the candidate under the review transaction's write lock."""
        try:
            source = await self.get(source_id)
        except UnassignedSourceNotFoundException as exc:
            raise CandidateReviewConflictError(
                "Unassigned source no longer exists"
            ) from exc
        if source.status != "unmatched":
            raise CandidateReviewConflictError("Only unmatched sources may be reviewed")
        if version is not None and version != source.version:
            raise CandidateReviewConflictError("Unassigned source review is stale")
        return source

    async def merge(self, command: CandidateMergeCommand) -> CandidateMerge:
        if command.source_id == command.target_source_id:
            raise CandidateReviewConflictError("A source cannot be merged into itself")
        async with self.connection.transaction():
            source = await self.unmatched(command.source_id, command.expected_version)
            target = await self.unmatched(command.target_source_id)
            await self.fluxes.move_to_source(
                source_id=source.source_id, target_source_id=target.source_id
            )

            source.status = "merged"
            source.reviewed_by = command.reviewer
            source.reviewed_at = datetime.now(UTC)
            source.review_metadata = {
                "target_source_id": str(target.source_id),
                "reason": command.reason,
            }
            source.version += 1
            target.first_seen = min(source.first_seen, target.first_seen)
            target.last_seen = max(source.last_seen, target.last_seen)
            target.version += 1
            self.write_review(source)
            self.write_review(target)
        return CandidateMerge(
            source_id=source.source_id, target_source_id=target.source_id
        )

    async def decide(
        self, command: CandidateDecisionCommand
    ) -> CandidateReviewDecision:
        if command.queue_historical_extraction:
            raise HistoricalExtractionUnavailableError(
                "Queuing historical extraction requires a PostgreSQL or TimescaleDB backend"
            )

        async with self.connection.transaction() as db:
            source = await self.unmatched(command.source_id, command.expected_version)
            if command.outcome == "noise":
                assignment = PhotometryAssignment.NOISE
            else:
                assignment = PhotometryAssignment.ASSIGNED
                name = command.novel_name or command.external_evidence.identifier
                db.execute(
                    "UPDATE sources SET name = ? WHERE source_id = ?",
                    (name, str(source.source_id)),
                )

            for table in ("flux_measurements", "cutouts"):
                db.execute(
                    f"UPDATE {table} SET assignment = ? WHERE source_id = ? AND assignment = ?",
                    (
                        assignment,
                        str(source.source_id),
                        PhotometryAssignment.UNASSIGNED,
                    ),
                )

            source.status = command.outcome
            source.version += 1
            source.reviewed_by = command.reviewer
            source.reviewed_at = datetime.now(UTC)
            source.review_metadata = decision_metadata(command)
            self.write_review(source)
        return CandidateReviewDecision(
            source_id=source.source_id, outcome=command.outcome
        )

    async def delete(self, source_id: UUID) -> None:
        async with self.connection.transaction() as db:
            cursor = db.execute(
                """UPDATE sources SET status = NULL, first_seen = NULL, last_seen = NULL,
                       version = NULL, reviewed_by = NULL, reviewed_at = NULL, review_metadata = NULL
                   WHERE source_id = ? AND status IS NOT NULL""",
                (str(source_id),),
            )
            if not cursor.rowcount:
                raise UnassignedSourceNotFoundException(
                    f"Candidate {source_id} not found"
                )
