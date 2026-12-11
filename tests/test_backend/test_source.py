"""
Tests the source reading.
"""

import uuid
from datetime import UTC, datetime

import pytest
from psycopg.errors import UniqueViolation

from lightcurvedb.client.source import (
    source_read_all,
    source_read_in_radius,
)
from lightcurvedb.models.exceptions import SourceNotFoundException
from lightcurvedb.models.flags import PhotometryAssignment
from lightcurvedb.models.flux import FluxMeasurement
from lightcurvedb.models.source import Source, SourceProperties
from lightcurvedb.storage.postgres.source import PostgresSourceStorage


@pytest.mark.asyncio(loop_scope="session")
async def test_read_source(backend, setup_test_data):
    source = await backend.sources.get(setup_test_data[0])

    assert isinstance(source, Source)
    assert source.ra is not None
    assert source.dec is not None


@pytest.mark.asyncio(loop_scope="session")
async def test_read_all_sources(backend, setup_test_data):
    all_sources = await backend.sources.get_all()
    assert set(setup_test_data) <= {source.source_id for source in all_sources}


@pytest.mark.asyncio(loop_scope="session")
async def test_source_read_all_includes_median_flux(backend, setup_test_data):
    original = await backend.sources.get(setup_test_data[0])
    saved = SourceProperties(median_flux={"other_90": 11.0}, catalog="ACT")
    await backend.sources.update(original.model_copy(update={"properties": saved}))
    try:
        sources = await source_read_all(backend)
    finally:
        await backend.sources.update(original)
    sources_by_id = {source.source_id: source for source in sources}

    # Every seeded source has flux measurements in exactly 4 of the 6 bands.
    seeded_source = sources_by_id[setup_test_data[0]]

    assert seeded_source.properties is not None
    assert seeded_source.properties.catalog == "ACT"
    medians = seeded_source.properties.median_flux.copy()
    assert medians.pop("other_90") == 11.0
    assert len(medians) == 4

    for key, value in medians.items():
        module, _, frequency = key.rpartition("_")
        assert module == "i1"
        assert int(frequency) in (30, 40, 90, 150, 220, 280)
        assert isinstance(value, float)


@pytest.mark.asyncio(loop_scope="session")
async def test_source_read_all_can_require_catalog_flux(backend):
    historical = Source(ra=12.0, dec=34.0)
    unobserved = Source(
        ra=13.0, dec=34.0, properties=SourceProperties(median_flux={"i1_90": 2.0})
    )
    candidate = Source(ra=14.0, dec=34.0)
    await backend.sources.create_batch([historical, unobserved, candidate])
    measurement = FluxMeasurement(
        measurement_id=uuid.uuid4(),
        source_id=historical.source_id,
        time=datetime(2019, 7, 1, tzinfo=UTC),
        module="i1",
        frequency=90,
        ra=12.0,
        dec=34.0,
        ra_uncertainty=None,
        dec_uncertainty=None,
        flux=1.0,
        flux_err=0.1,
        flags=1,
    )
    detection = measurement.model_copy(
        update={
            "measurement_id": uuid.uuid4(),
            "source_id": candidate.source_id,
            "ra": candidate.ra,
            "assignment": PhotometryAssignment.UNASSIGNED,
        }
    )
    await backend.fluxes.create_batch([measurement, detection])
    try:
        observed = await source_read_all(backend, observed_only=True)
        observed_ids = {source.source_id for source in observed}
        assert historical.source_id in observed_ids
        assert unobserved.source_id not in observed_ids
        assert candidate.source_id not in observed_ids

        all_sources = await source_read_all(backend)
        assert {unobserved.source_id, candidate.source_id} <= {
            source.source_id for source in all_sources
        }
    finally:
        await backend.fluxes.delete(measurement.measurement_id)
        await backend.unassigned_fluxes.delete(detection.measurement_id)
        for source in (historical, unobserved, candidate):
            await backend.sources.delete(source.source_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_source_read_in_radius(backend):
    sources_in_radius = await source_read_in_radius((0, 0), 80.0, backend=backend)
    assert len(sources_in_radius) > 0

    for source in sources_in_radius:
        assert source.ra > -80.0
        assert source.ra < 80.0
        assert source.dec > -80.0
        assert source.dec < 80.0

    with pytest.raises(ValueError):
        await source_read_in_radius((0, 0), -80.0, backend=backend)

    with pytest.raises(ValueError):
        await source_read_in_radius((0, -100), 1.0, backend=backend)


@pytest.mark.asyncio(loop_scope="session")
async def test_source_read_in_radius_wraps_ra(backend):
    east = Source(ra=179.8, dec=0)
    west = Source(ra=180.2, dec=0)
    await backend.sources.create_batch([east, west])
    try:
        sources = await source_read_in_radius((180.1, 0), 0.5, backend)
        equivalent_sources = await source_read_in_radius((-179.9, 0), 0.5, backend)
        source_ids = {source.source_id for source in sources}
        assert {east.source_id, west.source_id} <= source_ids
        assert {source.source_id for source in equivalent_sources} == source_ids
    finally:
        await backend.sources.delete(east.source_id)
        await backend.sources.delete(west.source_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_read_source_fails(backend):
    with pytest.raises(SourceNotFoundException):
        await backend.sources.get(uuid.uuid4())


@pytest.mark.asyncio(loop_scope="session")
async def test_add_read_remove_source(backend):
    source = Source(ra=2.134, dec=89.37, variable=True, extra={"haha": "hoho"})
    id = await backend.sources.create(source=source)

    read_source = await backend.sources.get(id)

    assert read_source.ra == source.ra
    assert read_source.dec == source.dec
    assert read_source.variable == source.variable

    await backend.sources.delete(id)

    with pytest.raises(SourceNotFoundException):
        await backend.sources.get(id)

    with pytest.raises(SourceNotFoundException):
        await backend.sources.delete(id)


@pytest.mark.asyncio(loop_scope="session")
async def test_source_batch_preserves_existing_source(backend, setup_test_data):
    if not isinstance(backend.sources, PostgresSourceStorage):
        pytest.skip("PostgreSQL source batch conflict handling")

    existing = await backend.sources.get(setup_test_data[0])
    duplicate = existing.model_copy(update={"name": "Replacement"})
    new = Source(ra=3, dec=4)

    with pytest.raises(UniqueViolation):
        await backend.sources.create(duplicate)

    batch = [duplicate, new]
    source_ids = await backend.sources.create_batch(batch)
    try:
        assert source_ids == [existing.source_id, new.source_id]
        assert await backend.sources.create_batch(batch) == source_ids
        assert await backend.sources.get(existing.source_id) == existing
        assert await backend.sources.get(new.source_id) == new
    finally:
        await backend.sources.delete(new.source_id)
