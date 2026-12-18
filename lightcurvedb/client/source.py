"""
Extensions to core for sources.
"""

import asyncio
from math import cos, radians

from lightcurvedb.models.flux_filter import FluxFilter
from lightcurvedb.models.source import Source, SourceProperties, signed_ra
from lightcurvedb.storage.prototype.backend import Backend


async def source_read_all(
    backend: Backend, filters: FluxFilter | None = None, *, observed_only: bool = False
) -> list[Source]:
    """
    Read all sources, with computed properties (e.g. median flux per module
    and frequency) merged into the stored catalog properties.

    With observed_only, include sources with at least one catalog-assigned
    flux measurement at any observation time. Pass a FluxFilter to use
    windowed summaries.
    """
    if filters is not None:
        return await _source_read_with_flux_filter(
            backend, filters, observed_only=observed_only
        )

    sources, median_flux_by_source = await asyncio.gather(
        backend.sources.get_all(),
        backend.analysis.get_median_flux_for_all_sources(),
    )

    if observed_only:
        observed_ids = set(await backend.fluxes.observed_source_ids())
        sources = [source for source in sources if source.source_id in observed_ids]

    for source in sources:
        per_module_frequency = median_flux_by_source.get(source.source_id)
        if per_module_frequency:
            properties = source.properties or SourceProperties()
            properties.median_flux = properties.median_flux | per_module_frequency
            source.properties = properties

    return sources


async def _source_read_with_flux_filter(
    backend: Backend, filters: FluxFilter, *, observed_only: bool
) -> list[Source]:
    """Read sources with the requested flux statistic and bounds."""
    summaries = await backend.analysis.get_flux_summaries(filters)
    sources = (
        await backend.sources.get_all()
        if filters.flux_frequency is None
        else await backend.sources.get_by_ids(list(summaries))
    )

    if observed_only and filters.flux_frequency is None:
        observed_ids = set(await backend.fluxes.observed_source_ids())
        sources = [source for source in sources if source.source_id in observed_ids]

    for source in sources:
        series = summaries.get(source.source_id, {})
        if series or source.properties is not None:
            properties = source.properties or SourceProperties()
            source.properties = properties.model_copy(
                update={
                    "flux_summaries": series,
                    "median_flux": {
                        band: value.median_mjy
                        for band, value in series.items()
                        if value.median_mjy is not None
                    },
                }
            )
    return sources


async def source_read_in_radius(
    center: tuple[float, float], radius: float, backend: Backend
) -> list[Source]:
    """
    Read sources in a bounding square of half-width `radius` degrees.

    The center is (RA, Dec) in degrees. RA accepts either the signed or
    unsigned convention, and Dec is in [-90, 90]. Longitude half-width
    scales by 1/cos(Dec). A box touching either pole includes every
    longitude within its declination range.
    """
    ra, dec = center
    ra = signed_ra(ra)
    if not -90 <= dec <= 90:
        raise ValueError(f"Dec out of bounds {dec}")

    if not radius > 0:
        raise ValueError(
            f"Radius value {radius} unacceptable, must be strictly positive"
        )

    dec_min = max(-90.0, dec - radius)
    dec_max = min(90.0, dec + radius)
    if dec_min == -90 or dec_max == 90:
        ra_min, ra_max = -180.0, 180.0
    else:
        half_width = radius / cos(radians(dec))
        ra_min = (ra - half_width + 180) % 360 - 180
        ra_max = (ra + half_width + 180) % 360 - 180

    return await backend.sources.get_in_bounds(
        ra_min=ra_min, ra_max=ra_max, dec_min=dec_min, dec_max=dec_max
    )
