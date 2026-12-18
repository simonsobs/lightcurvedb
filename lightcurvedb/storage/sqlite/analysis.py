"""SQLite source filter summaries."""

from uuid import UUID

from lightcurvedb.models.flux_filter import FluxFilter, FluxSummary
from lightcurvedb.storage.flux_filter import (
    BACKFILL_STATISTICS,
    SEED,
    SQLITE_SCHEMA,
    SQLITE_TRIGGERS,
    STATISTIC_COLUMNS,
    STATISTIC_INDEXES,
    refresh_query,
    summaries_by_source,
    summary_query,
)
from lightcurvedb.storage.parquet.analysis import PandasAnalysis


class SQLiteAnalysis(PandasAnalysis):
    async def setup(self) -> None:
        connection = self.flux_storage.connection
        refresh = refresh_query(postgres=False)
        async with connection.transaction() as db:
            await db.create_schema(SQLITE_SCHEMA)
            columns = {
                row[1]
                for row in db.execute("PRAGMA table_info(source_band_flux_summary)")
            }
            for column, kind in STATISTIC_COLUMNS.items():
                if column not in columns:
                    db.execute(
                        f"ALTER TABLE source_band_flux_summary ADD COLUMN {column} {kind}"
                    )
            await db.create_schema(STATISTIC_INDEXES + SQLITE_TRIGGERS)
            db.execute(SEED)
            db.execute(BACKFILL_STATISTICS)
            db.execute(refresh)
        connection.refresh_flux_summaries = refresh

    async def get_flux_summaries(
        self, filters: FluxFilter
    ) -> dict[UUID, dict[str, FluxSummary]]:
        query, params = summary_query(filters, postgres=False)
        async with self.flux_storage.connection.transaction(write=False) as db:
            return summaries_by_source(db.execute(query, params))
