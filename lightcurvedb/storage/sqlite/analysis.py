"""SQLite source filter summaries."""

from uuid import UUID

from lightcurvedb.models.flux_filter import FluxFilter, FluxSummary
from lightcurvedb.storage.flux_filter import (
    SEED,
    SQLITE_SCHEMA,
    refresh_query,
    summaries_by_source,
    summary_query,
)
from lightcurvedb.storage.parquet.analysis import PandasAnalysis


class SQLiteAnalysis(PandasAnalysis):
    async def setup(self) -> None:
        connection = self.flux_storage.connection
        refresh = refresh_query(postgres=False)
        await connection.create_schema(SQLITE_SCHEMA + SEED + ";" + refresh)
        connection.refresh_flux_summaries = refresh

    async def get_flux_summaries(
        self, filters: FluxFilter
    ) -> dict[UUID, dict[str, FluxSummary]]:
        query, params = summary_query(filters, postgres=False)
        async with self.flux_storage.connection.transaction(write=False) as db:
            return summaries_by_source(db.execute(query, params))
