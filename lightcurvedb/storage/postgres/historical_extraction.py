"""PostgreSQL and TimescaleDB storage for historical extraction requests."""

from uuid import UUID

from psycopg import AsyncCursor
from psycopg.rows import class_row

from lightcurvedb.models.historical_extraction import (
    HistoricalExtractionRun,
    HistoricalExtractionStatus,
)
from lightcurvedb.storage.postgres.pooler import PostgresPoolUser
from lightcurvedb.storage.postgres.schema import HISTORICAL_EXTRACTION_RUNS_TABLE
from lightcurvedb.storage.prototype.historical_extraction import (
    ProvidesHistoricalExtractionStorage,
)

ALLOWED_TRANSITIONS = {
    "queued": {"running", "failed"},
    "running": {"completed", "failed"},
    "failed": {"queued"},
    "completed": set(),
}


class PostgresHistoricalExtractionStorage(
    PostgresPoolUser, ProvidesHistoricalExtractionStorage
):
    async def setup(self) -> None:
        await self.setup_schema(HISTORICAL_EXTRACTION_RUNS_TABLE)

    @staticmethod
    async def enqueue_with_cursor(cursor: AsyncCursor, *, source_id: UUID) -> UUID:
        """Queue an extraction in the transaction that confirms the source."""
        await cursor.execute(
            """
            INSERT INTO historical_extraction_runs (source_id)
            VALUES (%s)
            RETURNING extraction_id
            """,
            (source_id,),
        )
        row = await cursor.fetchone()
        if row is None:
            raise RuntimeError("Historical extraction insert returned no ID")
        return row["extraction_id"]

    async def get_run(self, extraction_id: UUID) -> HistoricalExtractionRun | None:
        async with self.cursor(
            row_factory=class_row(HistoricalExtractionRun)
        ) as cursor:
            await cursor.execute(
                "SELECT * FROM historical_extraction_runs WHERE extraction_id = %s",
                (extraction_id,),
            )
            return await cursor.fetchone()

    async def update_status(
        self,
        run: HistoricalExtractionRun,
        status: HistoricalExtractionStatus,
        *,
        last_error: str | None = None,
    ) -> HistoricalExtractionRun | None:
        """Apply a transition if the run still matches the caller's snapshot."""
        if status not in ALLOWED_TRANSITIONS[run.status]:
            raise ValueError(
                f"Cannot change extraction status from {run.status} to {status}"
            )
        if last_error is not None and status != "failed":
            raise ValueError("last_error requires a failed extraction")

        async with self.cursor(
            row_factory=class_row(HistoricalExtractionRun)
        ) as cursor:
            await cursor.execute(
                """
                UPDATE historical_extraction_runs
                SET status = %(status)s, last_error = %(last_error)s,
                    updated_at = GREATEST(clock_timestamp(), updated_at + INTERVAL '1 microsecond')
                WHERE extraction_id = %(extraction_id)s
                    AND status = %(expected_status)s AND updated_at = %(expected_updated_at)s
                RETURNING *
                """,
                {
                    "extraction_id": run.extraction_id,
                    "expected_status": run.status,
                    "expected_updated_at": run.updated_at,
                    "status": status,
                    "last_error": last_error,
                },
            )
            return await cursor.fetchone()

    async def list_runs(
        self, status: HistoricalExtractionStatus, *, limit: int = 100
    ) -> list[HistoricalExtractionRun]:
        if limit < 1:
            raise ValueError("limit must be positive")

        async with self.cursor(
            row_factory=class_row(HistoricalExtractionRun)
        ) as cursor:
            await cursor.execute(
                """
                SELECT * FROM historical_extraction_runs
                WHERE status = %s ORDER BY created_at, extraction_id LIMIT %s
                """,
                (status, limit),
            )
            return await cursor.fetchall()
