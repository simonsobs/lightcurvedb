"""
Analysis of flux measurements and lightcurves.
"""

from datetime import datetime
from typing import Protocol
from uuid import UUID

from lightcurvedb.models.flux_filter import FluxFilter, FluxSummary
from lightcurvedb.models.statistics import SourceStatistics


class ProvidesAnalysis(Protocol):
    async def get_flux_summaries(
        self,
        filters: FluxFilter,
    ) -> dict[UUID, dict[str, FluxSummary]]:
        """Return eligible flux medians and their measurement windows."""
        ...

    async def setup(self) -> None:
        """
        Setup any necessary tables or indexes for analysis.
        """
        ...

    async def get_source_statistics_for_frequency_and_module(
        self,
        source_id: UUID,
        module: str,
        frequency: int,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> SourceStatistics:
        """
        Get statistics for a given source for a specific frequency and module.
        Supports "module = 'all'" to get statistics across all modules for the
        given frequency.
        """
        ...

    async def get_source_statistics_for_frequency(
        self,
        source_id: UUID,
        frequency: int,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> SourceStatistics:
        """
        Get source statistics for a given frequency.
        """
        ...

    async def get_source_statistics(
        self,
        source_id: UUID,
        collate_modules: bool = False,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> dict[str, SourceStatistics]:
        """
        Get source statistics across all frequencies and modules.
        """
        ...

    async def get_median_flux_for_all_sources(self) -> dict[UUID, dict[str, float]]:
        """
        Get the median flux for every source, grouped by module and frequency
        (keyed as f"{module}_{frequency}"), in a single batched operation
        (avoids one query per source).
        """
        ...
