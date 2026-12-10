"""
PostgreSQL implementation of unassigned source storage.
"""

import json
from typing import Literal
from uuid import UUID

from psycopg.rows import class_row, dict_row

from lightcurvedb.models import CandidateReviewConflictError, Source
from lightcurvedb.models.exceptions import UnassignedSourceNotFoundException
from lightcurvedb.models.flags import PhotometryAssignment
from lightcurvedb.models.review import (
    CandidateDecisionCommand,
    CandidateMerge,
    CandidateMergeCommand,
    CandidateReviewDecision,
    decision_metadata,
)
from lightcurvedb.storage.postgres.historical_extraction import (
    PostgresHistoricalExtractionStorage,
)
from lightcurvedb.storage.postgres.pooler import PostgresPoolUser
from lightcurvedb.storage.postgres.schema import REVIEW_OBSERVATIONS, SOURCES_TABLE
from lightcurvedb.storage.postgres.source import source_parameters
from lightcurvedb.storage.postgres.unassigned_flux import move_candidate_observations
from lightcurvedb.storage.prototype.unassigned_source import (
    ProvidesUnassignedSourceStorage,
)
from lightcurvedb.storage.review_queries import validate_review_cone


class PostgresUnassignedSourceStorage(
    ProvidesUnassignedSourceStorage, PostgresPoolUser
):
    """
    PostgreSQL storage for sources awaiting cross-match review.
    """

    async def setup(self) -> None:
        await self.setup_schema(SOURCES_TABLE)

    async def get(self, source_id: UUID) -> Source:
        """
        Retrieve an unassigned source by ID.
        """
        query = """
            SELECT * FROM sources WHERE source_id = %(source_id)s AND status IS NOT NULL
        """

        with self.tracer.start_as_current_span("get_unassigned_source") as span:
            span.set_attribute("unassigned_source.source_id", str(source_id))

            async with self.cursor(row_factory=class_row(Source)) as cur:
                await cur.execute(query, {"source_id": source_id})
                row = await cur.fetchone()

            if row is None:
                raise UnassignedSourceNotFoundException(
                    f"Unassigned source {source_id} not found"
                )
            return row

    async def replace(self, source: Source) -> None:
        """Replace the review fields on an existing candidate."""
        if source.status is None:
            raise ValueError("Replacing a review requires a review status")

        query = """
            UPDATE sources
            SET first_seen = %(first_seen)s, last_seen = %(last_seen)s, status = %(status)s,
                version = %(version)s, reviewed_by = %(reviewed_by)s,
                reviewed_at = %(reviewed_at)s,
                review_metadata = %(review_metadata)s
            WHERE source_id = %(source_id)s AND status IS NOT NULL
        """

        with self.tracer.start_as_current_span("replace_unassigned_source") as span:
            span.set_attribute("unassigned_source.source_id", str(source.source_id))

            async with self.cursor() as cur:
                await cur.execute(query, source_parameters(source))
                if cur.rowcount == 0:
                    raise UnassignedSourceNotFoundException(
                        f"Unassigned source {source.source_id} not found"
                    )

    async def merge(self, command: CandidateMergeCommand) -> CandidateMerge:
        """
        Merge one unmatched source into another in a single transaction.
        """
        if command.source_id == command.target_source_id:
            raise CandidateReviewConflictError(
                "An unassigned source cannot be merged into itself"
            )

        locked_sources_query = """
            WITH locked_sources AS (
                SELECT source_id, status, version, first_seen, last_seen
                FROM sources
                WHERE source_id = ANY(%(source_ids)s) AND status IS NOT NULL
                ORDER BY source_id
                FOR NO KEY UPDATE
            )
            SELECT * FROM locked_sources
        """
        update_source_query = """
            UPDATE sources
            SET status = 'merged', version = version + 1,
                reviewed_by = %(reviewer)s, reviewed_at = CURRENT_TIMESTAMP,
                review_metadata = %(review_metadata)s::jsonb
            WHERE source_id = %(source_id)s
        """
        update_target_query = """
            UPDATE sources
            SET first_seen = LEAST(first_seen, %(source_first_seen)s),
                last_seen = GREATEST(last_seen, %(source_last_seen)s),
                version = version + 1
            WHERE source_id = %(target_source_id)s
        """

        with self.tracer.start_as_current_span("merge_unassigned_source") as span:
            span.set_attribute("unassigned_source.source_id", str(command.source_id))
            span.set_attribute(
                "unassigned_source.target_source_id", str(command.target_source_id)
            )

            async with self.pool.connection() as connection:
                async with connection.transaction():
                    async with connection.cursor(row_factory=dict_row) as cursor:
                        await cursor.execute(
                            locked_sources_query,
                            {
                                "source_ids": sorted(
                                    (command.source_id, command.target_source_id),
                                    key=str,
                                )
                            },
                        )
                        locked = {
                            row["source_id"]: row for row in await cursor.fetchall()
                        }
                        source = locked.get(command.source_id)
                        target = locked.get(command.target_source_id)

                        if source is None or target is None:
                            raise CandidateReviewConflictError(
                                "Unassigned source no longer exists"
                            )

                        self._validate_unmatched(
                            source["status"],
                            source["version"],
                            command.expected_version,
                        )

                        if target["status"] != "unmatched":
                            raise CandidateReviewConflictError(
                                "Only unmatched sources may be merge targets"
                            )

                        await move_candidate_observations(
                            cursor, command.source_id, command.target_source_id
                        )

                        await cursor.execute(
                            update_source_query,
                            {
                                "source_id": command.source_id,
                                "reviewer": command.reviewer,
                                "review_metadata": json.dumps(
                                    {
                                        "target_source_id": str(
                                            command.target_source_id
                                        ),
                                        "reason": command.reason,
                                    }
                                ),
                            },
                        )

                        await cursor.execute(
                            update_target_query,
                            {
                                "target_source_id": command.target_source_id,
                                "source_first_seen": source["first_seen"],
                                "source_last_seen": source["last_seen"],
                            },
                        )

        return CandidateMerge(
            source_id=command.source_id,
            target_source_id=command.target_source_id,
        )

    async def decide(
        self, command: CandidateDecisionCommand
    ) -> CandidateReviewDecision:
        """
        Record one terminal source decision in a single transaction.
        """
        locked_source_query = """
            SELECT status, version, ra, dec
            FROM sources
            WHERE source_id = %(source_id)s AND status IS NOT NULL
            FOR NO KEY UPDATE
        """
        update_source_query = """
            UPDATE sources
            SET status = %(outcome)s, version = version + 1,
                name = COALESCE(%(name)s, name),
                reviewed_by = %(reviewer)s, reviewed_at = CURRENT_TIMESTAMP,
                review_metadata = %(review_metadata)s::jsonb
            WHERE source_id = %(source_id)s
        """

        with self.tracer.start_as_current_span("decide_unassigned_source") as span:
            span.set_attribute("unassigned_source.source_id", str(command.source_id))
            span.set_attribute("unassigned_source.outcome", command.outcome)

            name = command.novel_name
            if command.external_evidence is not None:
                name = command.external_evidence.identifier
            historical_extraction_id = None

            async with self.pool.connection() as connection:
                async with connection.transaction():
                    async with connection.cursor(row_factory=dict_row) as cursor:
                        await cursor.execute(
                            locked_source_query,
                            {"source_id": command.source_id},
                        )
                        source = await cursor.fetchone()

                        if source is None:
                            raise CandidateReviewConflictError(
                                "Unassigned source no longer exists"
                            )

                        self._validate_unmatched(
                            source["status"],
                            source["version"],
                            command.expected_version,
                        )

                        if command.queue_historical_extraction and (
                            source["ra"] is None or source["dec"] is None
                        ):
                            raise CandidateReviewConflictError(
                                "Historical extraction requires a fixed source position"
                            )

                        assignment = (
                            PhotometryAssignment.NOISE
                            if command.outcome == "noise"
                            else PhotometryAssignment.ASSIGNED
                        )
                        for table in ("flux_measurements", "cutouts"):
                            await cursor.execute(
                                f"UPDATE {table} SET assignment = %s WHERE source_id = %s AND assignment = %s",
                                (
                                    assignment,
                                    command.source_id,
                                    PhotometryAssignment.UNASSIGNED,
                                ),
                            )

                        if command.queue_historical_extraction:
                            historical_extraction_id = await PostgresHistoricalExtractionStorage.enqueue_with_cursor(
                                cursor, source_id=command.source_id
                            )

                        review_metadata = decision_metadata(
                            command, historical_extraction_id=historical_extraction_id
                        )
                        await cursor.execute(
                            update_source_query,
                            {
                                "source_id": command.source_id,
                                "outcome": command.outcome,
                                "name": name,
                                "reviewer": command.reviewer,
                                "review_metadata": (
                                    json.dumps(review_metadata)
                                    if review_metadata is not None
                                    else None
                                ),
                            },
                        )

        return CandidateReviewDecision(
            source_id=command.source_id,
            outcome=command.outcome,
            historical_extraction_id=historical_extraction_id,
        )

    @staticmethod
    def _validate_unmatched(status: str, version: int, expected_version: int) -> None:
        if status != "unmatched":
            raise CandidateReviewConflictError(
                "Only unmatched sources may receive a review decision"
            )

        if version != expected_version:
            raise CandidateReviewConflictError("Unassigned source review is stale")

    async def get_all(
        self,
        status: Literal["unmatched", "merged", "external_match", "novel", "noise"]
        | None = None,
    ) -> list[Source]:
        """
        Retrieve all unassigned sources, optionally filtered by status.
        """
        query = """
            SELECT * FROM sources WHERE status IS NOT NULL
        """
        params = {}
        if status is not None:
            query += " AND status = %(status)s"
            params["status"] = status
        query += " ORDER BY last_seen DESC, source_id"

        with self.tracer.start_as_current_span("get_all_unassigned_sources"):
            async with self.cursor(row_factory=class_row(Source)) as cur:
                await cur.execute(query, params)
                return await cur.fetchall()

    async def get_in_radius(
        self,
        *,
        ra: float,
        dec: float,
        radius_arcmin: float,
        status: Literal["unmatched", "merged", "external_match", "novel", "noise"]
        | None = None,
    ) -> list[Source]:
        """Retrieve sources in an ICRS great-circle cone ordered by separation."""
        validate_review_cone(ra, dec, radius_arcmin)
        query = f"""
            WITH reviewed AS (
                SELECT * FROM sources WHERE status IS NOT NULL
                    AND (%(status)s::text IS NULL OR status = %(status)s)
            ), positions AS (
                SELECT source_id, ra, dec FROM reviewed
                WHERE ra IS NOT NULL AND dec IS NOT NULL
                UNION ALL
                SELECT flux.source_id, flux.ra, flux.dec FROM reviewed
                JOIN flux_measurements AS flux USING (source_id)
                WHERE (reviewed.ra IS NULL OR reviewed.dec IS NULL) AND {REVIEW_OBSERVATIONS}
            ), distances AS (
                SELECT source_id, min(degrees(2 * asin(least(1.0, sqrt(
                    power(sin(radians((dec - %(dec)s) / 2)), 2)
                    + cos(radians(%(dec)s)) * cos(radians(dec))
                    * power(sin(radians((ra - %(ra)s) / 2)), 2)
                )))) * 60.0) AS separation_arcmin
                FROM positions GROUP BY source_id
            )
            SELECT reviewed.* FROM reviewed JOIN distances USING (source_id)
            WHERE separation_arcmin <= %(radius_arcmin)s
            ORDER BY separation_arcmin, source_id
        """
        params = {
            "ra": ra % 360.0,
            "dec": dec,
            "radius_arcmin": radius_arcmin,
            "status": status,
        }

        with self.tracer.start_as_current_span("get_unassigned_sources_in_radius"):
            async with self.cursor(row_factory=class_row(Source)) as cur:
                await cur.execute(query, params)
                return await cur.fetchall()

    async def delete(self, source_id: UUID) -> None:
        """
        Clear the source's review history.
        """
        with self.tracer.start_as_current_span("delete_unassigned_source") as span:
            span.set_attribute("unassigned_source.source_id", str(source_id))
            async with self.cursor() as cur:
                await cur.execute(
                    """UPDATE sources SET status = NULL, version = NULL, first_seen = NULL, last_seen = NULL,
                           reviewed_by = NULL, reviewed_at = NULL, review_metadata = NULL
                       WHERE source_id = %s AND status IS NOT NULL""",
                    (source_id,),
                )
                if not cur.rowcount:
                    raise UnassignedSourceNotFoundException(
                        f"Unassigned source {source_id} not found"
                    )
