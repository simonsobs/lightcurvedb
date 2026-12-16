"""SQLite source filter summaries."""

from uuid import UUID

from lightcurvedb.models.flux_filter import FluxFilter, FluxSummary
from lightcurvedb.storage.flux_filter import (
    SEED,
    SQLITE_SCHEMA,
    summaries_by_source,
    summary_queries,
)
from lightcurvedb.storage.parquet.analysis import PandasAnalysis


class SQLiteAnalysis(PandasAnalysis):
    async def setup(self) -> None:
        await self.flux_storage.connection.create_schema(SQLITE_SCHEMA + SEED)

    async def get_flux_summaries(
        self, filters: FluxFilter
    ) -> dict[UUID, dict[str, FluxSummary]]:
        refresh, refresh_params, query, params = summary_queries(
            filters, postgres=False
        )
        async with self.flux_storage.connection.transaction(
            write=refresh is not None
        ) as db:
            if refresh is not None:
                db.execute(refresh, refresh_params)
            return summaries_by_source(db.execute(query, params))
