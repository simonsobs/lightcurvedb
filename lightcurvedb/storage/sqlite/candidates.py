"""Candidate review operations against the local SQLite database."""

from datetime import UTC, datetime
from uuid import UUID

import astropy.units as u
from astropy.coordinates import SkyCoord

from lightcurvedb.models import (
    CandidateDecisionCommand,
    CandidateMerge,
    CandidateMergeCommand,
    CandidateReviewConflictError,
    CandidateReviewDecision,
    HistoricalExtractionUnavailableError,
    Source,
    UnassignedSource,
    UnassignedSourceNotFoundException,
)
from lightcurvedb.models.review import decision_metadata
from lightcurvedb.storage.sqlite.connection import SQLiteConnection
from lightcurvedb.storage.sqlite.source import SQLiteSourceStorage
from lightcurvedb.storage.sqlite.table import SQLiteTable


class SQLiteUnassignedSourceStorage(SQLiteTable):
    table = "unassigned_sources"
    model = UnassignedSource
    not_found = UnassignedSourceNotFoundException
    json_columns = ("extra", "review_metadata")
    schema = """
        CREATE TABLE IF NOT EXISTS unassigned_sources (
            source_id TEXT PRIMARY KEY NOT NULL,
            ra REAL NOT NULL CHECK (ra BETWEEN -180 AND 180),
            dec REAL NOT NULL CHECK (dec BETWEEN -90 AND 90),
            first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'unmatched'
                CHECK (status IN ('unmatched', 'merged', 'external_match', 'novel', 'noise')),
            version INTEGER NOT NULL DEFAULT 1 CHECK (version > 0),
            reviewed_by TEXT, reviewed_at TEXT, review_metadata TEXT, extra TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_unassigned_sources_status ON unassigned_sources(status, last_seen);
    """

    def __init__(self, connection: SQLiteConnection, sources: SQLiteSourceStorage):
        super().__init__(connection)
        self.sources = sources

    async def create(self, source: UnassignedSource) -> UUID:
        async with self.connection.transaction():
            self.insert([source])
        return source.source_id

    async def get(self, source_id: UUID) -> UnassignedSource:
        return await self.one(source_id=source_id)

    async def get_all(self, status=None) -> list[UnassignedSource]:
        if status is None:
            return await self.select("ORDER BY last_seen DESC, source_id")
        return await self.select(
            "WHERE status = ? ORDER BY last_seen DESC, source_id", (status,)
        )

    async def get_in_radius(
        self, *, ra: float, dec: float, radius_arcmin: float, status=None
    ) -> list[UnassignedSource]:
        sources = await self.get_all(status=status)
        if not sources:
            return []
        positions = SkyCoord(
            [s.ra for s in sources], [s.dec for s in sources], unit=u.deg
        )
        distances = positions.separation(SkyCoord(ra, dec, unit=u.deg)).arcminute
        return [
            sources[i] for i in distances.argsort() if distances[i] <= radius_arcmin
        ]

    async def replace(self, source: UnassignedSource) -> None:
        async with self.connection.transaction():
            self.update_row(source, "source_id")

    async def unmatched(
        self, source_id: UUID, version: int | None = None
    ) -> UnassignedSource:
        """Load the candidate under the review transaction's write lock."""
        try:
            source = await self.one(source_id=source_id)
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
            self.connection.execute(
                "UPDATE unassigned_flux_measurements SET source_id = ? WHERE source_id = ?",
                (str(target.source_id), str(source.source_id)),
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
            self.update_row(source, "source_id")
            self.update_row(target, "source_id")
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
        canonical_id = None
        async with self.connection.transaction():
            source = await self.unmatched(command.source_id, command.expected_version)
            if command.outcome != "noise":
                name = command.novel_name or command.external_evidence.identifier
                canonical = Source(ra=source.ra, dec=source.dec, name=name)
                self.sources.insert([canonical])
                canonical_id = canonical.source_id
                self.connection.execute(
                    """INSERT INTO flux_measurements (
                        measurement_id, source_id, frequency, module, time, ra, dec,
                        ra_uncertainty, dec_uncertainty, flux, flux_err, extra, flags, flag_overrides
                    ) SELECT measurement_id, ?, frequency, module, time, ra, dec,
                        ra_uncertainty, dec_uncertainty, flux, flux_err, extra, flags, flag_overrides
                    FROM unassigned_flux_measurements WHERE source_id = ?""",
                    (str(canonical_id), str(source.source_id)),
                )
            source.status = command.outcome
            source.version += 1
            source.reviewed_by = command.reviewer
            source.reviewed_at = datetime.now(UTC)
            source.review_metadata = decision_metadata(
                command, canonical_source_id=canonical_id
            )
            self.update_row(source, "source_id")
        return CandidateReviewDecision(
            source_id=source.source_id,
            outcome=command.outcome,
            canonical_source_id=canonical_id,
        )

    async def delete(self, source_id: UUID) -> None:
        await self.remove(source_id=source_id)
