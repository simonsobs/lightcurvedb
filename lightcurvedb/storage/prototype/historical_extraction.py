"""Storage interface for historical extraction requests."""

from typing import Protocol
from uuid import UUID

from lightcurvedb.models.historical_extraction import (
    HistoricalExtractionRun,
    HistoricalExtractionStatus,
)


class ProvidesHistoricalExtractionStorage(Protocol):
    async def setup(self) -> None: ...

    async def get_run(self, extraction_id: UUID) -> HistoricalExtractionRun | None: ...

    async def update_status(
        self,
        run: HistoricalExtractionRun,
        status: HistoricalExtractionStatus,
        *,
        last_error: str | None = None,
    ) -> HistoricalExtractionRun | None: ...

    async def list_runs(
        self, status: HistoricalExtractionStatus, *, limit: int = 100
    ) -> list[HistoricalExtractionRun]: ...
