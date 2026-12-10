"""Candidate review queries shared by storage providers."""

from math import isfinite

import astropy.units as u
from astropy.coordinates import SkyCoord

from lightcurvedb.models import Source
from lightcurvedb.models.flags import PhotometryAssignment
from lightcurvedb.storage.prototype.unassigned_flux import (
    ProvidesUnassignedFluxMeasurementStorage,
)

DETECTION_ASSIGNMENTS = (
    int(PhotometryAssignment.UNASSIGNED),
    int(PhotometryAssignment.NOISE),
)

UPDATE_REVIEW_FROM_FLUX = f"""
    UPDATE sources SET
        first_seen = CASE WHEN first_seen IS NULL OR NEW.time < first_seen
                          THEN NEW.time ELSE first_seen END,
        last_seen = CASE WHEN last_seen IS NULL OR NEW.time > last_seen
                         THEN NEW.time ELSE last_seen END,
        status = CASE WHEN NEW.assignment = {PhotometryAssignment.UNASSIGNED}
                      THEN 'unmatched' ELSE COALESCE(status, 'noise') END,
        version = COALESCE(version, 1)
    WHERE source_id = NEW.source_id AND (status IS NULL OR status IN ('unmatched', 'noise'))
        AND reviewed_by IS NULL AND reviewed_at IS NULL;
"""


def validate_review_cone(ra: float, dec: float, radius_arcmin: float) -> None:
    """Check the ICRS centre and angular radius before searching."""
    if not isfinite(ra) or not -90 <= dec <= 90:
        raise ValueError(
            "A cone requires finite coordinates and declination in [-90, 90]"
        )
    if not isfinite(radius_arcmin) or radius_arcmin < 0:
        raise ValueError("The cone radius must be finite and nonnegative")


async def review_sources_in_cone(
    sources: list[Source],
    fluxes: ProvidesUnassignedFluxMeasurementStorage,
    ra: float,
    dec: float,
    radius_arcmin: float,
) -> list[Source]:
    """Use fixed source positions or the nearest detection for unpositioned sources."""
    validate_review_cone(ra, dec, radius_arcmin)
    positions = []
    owners = []
    for source in sources:
        if source.ra is not None and source.dec is not None:
            positions.append((source.ra, source.dec))
            owners.append(source)
        else:
            for flux in await fluxes.get_for_source(source.source_id):
                positions.append((flux.ra, flux.dec))
                owners.append(source)

    if not positions:
        return []
    coordinates = SkyCoord(positions, unit=u.deg)
    distances = coordinates.separation(SkyCoord(ra, dec, unit=u.deg)).arcminute
    matches = {}
    for index in distances.argsort():
        if distances[index] <= radius_arcmin:
            source = owners[index]
            matches.setdefault(source.source_id, source)
    return list(matches.values())
