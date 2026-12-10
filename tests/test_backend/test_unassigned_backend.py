"""
Tests for unassigned source storage.
"""

import asyncio
from datetime import datetime, timedelta, timezone
from io import BytesIO
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from psycopg.errors import NumericValueOutOfRange

from lightcurvedb.models import (
    CandidateDecisionCommand,
    Cutout,
    FluxMeasurement,
    PhotometryAssignment,
    Source,
    SourceMetadata,
    UnassignedFluxMeasurement,
    UnassignedMeasurementMetadata,
)
from lightcurvedb.models.exceptions import UnassignedSourceNotFoundException
from lightcurvedb.storage.parquet.unassigned_source import PandasUnassignedSourceStorage


@pytest.fixture
def detection():
    return FluxMeasurement(
        measurement_id=uuid4(),
        source_id=uuid4(),
        time=datetime.now(timezone.utc),
        frequency=30,
        module="i1",
        ra=12.5,
        dec=-34.5,
        ra_uncertainty=None,
        dec_uncertainty=None,
        flux=1.5,
        flux_err=0.2,
        assignment=PhotometryAssignment.UNASSIGNED,
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_complete_review_round_trip(backend):
    now = datetime.now(timezone.utc)
    metadata = {
        "cross_matches": [{"name": "ACT J0020", "offset": 0.1}],
        "flags": ["blind"],
        "pipeline": {"release": 7},
    }
    evidence = {"catalog": "ACT", "matches": ["ACT J0020"]}
    source = Source(
        ra=-12,
        dec=30,
        name="ACT J0020",
        monitored=True,
        pointing=True,
        variable=True,
        flux_mjy=8.5,
        extra=metadata,
        properties={"median_flux": {"i1_30": 8}, "unit": "mJy"},
        first_seen=now - timedelta(days=5),
        last_seen=now - timedelta(days=2),
        status="external_match",
        version=4,
        reviewed_by="observer",
        reviewed_at=now,
        review_metadata=evidence,
    )
    fresh = Source(ra=1, dec=2)
    assert await backend.sources.create_batch([fresh, source]) == [
        fresh.source_id,
        source.source_id,
    ]
    assert await backend.sources.get(source.source_id) == source
    assert await backend.sources.fixed_sources(source_id=source.source_id) == [source]

    review = await backend.unassigned_sources.get(source.source_id)
    assert review == source
    assert review.extra.model_dump(exclude_unset=True) == metadata

    with pytest.raises(ValueError):
        await backend.unassigned_sources.replace(
            Source(source_id=source.source_id, ra=source.ra, dec=source.dec)
        )
    assert await backend.unassigned_sources.get(source.source_id) == review

    await backend.unassigned_sources.replace(
        review.model_copy(
            update={"version": 5, "review_metadata": {"audit": "checked"}}
        )
    )
    await backend.sources.update(source.model_copy(update={"name": "Calibrator"}))
    stored = await backend.sources.get(source.source_id)
    assert stored == source.model_copy(
        update={
            "name": "Calibrator",
            "version": 5,
            "review_metadata": {"audit": "checked"},
        }
    )
    with pytest.raises(ValueError):
        await backend.sources.update_fixed(source.source_id, {"version": 3})

    await backend.unassigned_sources.delete(source.source_id)
    cleared = await backend.sources.get(source.source_id)
    assert (cleared.ra, cleared.dec, cleared.extra) == (
        source.ra,
        source.dec,
        source.extra,
    )
    for row in (fresh, source):
        await backend.sources.delete(row.source_id)


@pytest.mark.parametrize(("assignment", "status"), [(1, "unmatched"), (3, "noise")])
@pytest.mark.asyncio(loop_scope="session")
async def test_detection_review_follows_flux_and_preserves_source(
    backend, detection, assignment, status
):
    now = detection.time
    source = Source(
        source_id=detection.source_id, ra=None, dec=None, name="Moving target"
    )
    await backend.sources.create(source)
    measurement = detection.model_copy(update={"assignment": assignment})
    first = now - timedelta(minutes=10)
    last = now + timedelta(minutes=20)
    earlier = measurement.model_copy(
        update={
            "measurement_id": uuid4(),
            "time": first.astimezone(timezone(timedelta(hours=3))),
            "ra": 13,
            "dec": -35,
        }
    )
    later = measurement.model_copy(update={"measurement_id": uuid4(), "time": last})
    await backend.fluxes.create(measurement)
    await backend.fluxes.create_batch([later, earlier])

    review = await backend.unassigned_sources.get(source.source_id)
    assert review.status == status
    assert (review.first_seen, review.last_seen) == (first, last)
    for observation in (earlier, later):
        matches = await backend.unassigned_sources.get_in_radius(
            ra=observation.ra, dec=observation.dec, radius_arcmin=0.1, status=status
        )
        assert matches.count(review) == 1
    stored = await backend.sources.get(source.source_id)
    assert stored == review
    assert (stored.ra, stored.dec, stored.name) == (None, None, "Moving target")
    if assignment == PhotometryAssignment.UNASSIGNED:
        await backend.unassigned_sources.decide(
            CandidateDecisionCommand(
                source_id=source.source_id,
                expected_version=1,
                reviewer="observer",
                outcome="noise",
            )
        )
        reviewed = await backend.unassigned_sources.get(source.source_id)
        followup = measurement.model_copy(
            update={"measurement_id": uuid4(), "time": last + timedelta(days=1)}
        )
        await backend.fluxes.create(followup)
        assert await backend.unassigned_sources.get(source.source_id) == reviewed
        await backend.unassigned_fluxes.delete(followup.measurement_id)

    for observation in (measurement, earlier, later):
        await backend.unassigned_fluxes.delete(observation.measurement_id)
    await backend.unassigned_sources.delete(source.source_id)
    assert await backend.sources.get(source.source_id) == source
    await backend.sources.delete(source.source_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_concurrent_flux_extends_review_span(backend, detection):
    if isinstance(backend.unassigned_sources, PandasUnassignedSourceStorage):
        pytest.skip("The Parquet backend supports a single writer")

    await backend.sources.create(Source(source_id=detection.source_id, ra=0, dec=0))
    rows = [
        detection.model_copy(
            update={
                "measurement_id": uuid4(),
                "time": detection.time + timedelta(minutes=minute),
                "ra": minute,
            }
        )
        for minute in (1, 0, 2)
    ]
    await asyncio.gather(*(backend.fluxes.create(row) for row in rows))
    review = await backend.unassigned_sources.get(detection.source_id)
    assert (review.first_seen, review.last_seen) == (rows[1].time, rows[2].time)
    assert (review.ra, review.dec) == (0, 0)
    for row in rows:
        await backend.unassigned_fluxes.delete(row.measurement_id)
    await backend.sources.delete(detection.source_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_failed_flux_batch_leaves_source_without_review(backend, detection):
    await backend.sources.create(Source(source_id=detection.source_id, ra=0, dec=0))
    invalid = detection.model_copy(
        update={"measurement_id": uuid4(), "frequency": 1 << 65}
    )
    with pytest.raises((OverflowError, NumericValueOutOfRange, pa.ArrowInvalid)):
        await backend.fluxes.create_batch([detection, invalid])
    assert await backend.unassigned_fluxes.get_for_source(detection.source_id) == []
    with pytest.raises(UnassignedSourceNotFoundException):
        await backend.unassigned_sources.get(detection.source_id)
    await backend.sources.delete(detection.source_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_unassigned_source_and_measurements(backend):
    assert backend.unassigned_sources is not None
    assert backend.unassigned_fluxes is not None

    now = datetime.now(timezone.utc)
    source = Source(
        source_id=uuid4(),
        ra=282.5,
        dec=-34.5,
        first_seen=now,
        last_seen=now,
        status="unmatched",
        version=1,
        extra=SourceMetadata(flags=["blind_search"]),
    )

    source_id = await backend.sources.create(source)
    source_read = await backend.unassigned_sources.get(source_id)

    assert source_read == source
    assert source_read.status == "unmatched"
    catalog = await backend.sources.get(source_id)
    assert catalog == source
    assert catalog.ra == -77.5

    measurement = UnassignedFluxMeasurement(
        measurement_id=uuid4(),
        source_id=source_id,
        frequency=30,
        module="i1",
        time=now,
        ra=12.5,
        dec=-34.5,
        ra_uncertainty=0.01,
        dec_uncertainty=0.01,
        flux=1.5,
        flux_err=0.2,
        extra=UnassignedMeasurementMetadata(flags=["candidate"], map_id="test-map"),
        flags=0x80000001,
        flag_overrides=1,
    )

    measurement_id = await backend.unassigned_fluxes.create(measurement)
    at_measurement = await backend.unassigned_sources.get_in_radius(
        ra=measurement.ra, dec=measurement.dec, radius_arcmin=1
    )
    assert source_id not in {match.source_id for match in at_measurement}
    catalog_id = await backend.sources.create(Source(ra=source.ra, dec=source.dec))
    assigned = measurement.model_copy(
        update={
            "measurement_id": uuid4(),
            "source_id": catalog_id,
            "assignment": PhotometryAssignment.DETACHED,
        }
    )
    await backend.unassigned_fluxes.create(assigned)

    measurement_read = await backend.unassigned_fluxes.get(measurement_id)
    measurements = await backend.unassigned_fluxes.get_for_source(source_id)

    assert measurement_read == measurement
    assert measurements == [measurement]
    (catalog_measurement,) = await backend.fluxes.get_all_for_source(catalog_id)
    assert catalog_measurement.model_dump() == assigned.model_dump()
    for grouping in ("frequency", "instrument"):
        lightcurve = await backend.lightcurves.get_source_lightcurve(
            catalog_id, grouping
        )
        (curve,) = lightcurve.lightcurves.values()
        assert curve.measurement_id == [assigned.measurement_id]
        assert curve[0].assignment == PhotometryAssignment.DETACHED

    await backend.unassigned_fluxes.delete(measurement_id)
    await backend.fluxes.delete(assigned.measurement_id)
    await backend.unassigned_sources.delete(source_id)
    await backend.sources.delete(catalog_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_unassigned_sources_in_radius_are_status_filtered_and_ordered(backend):
    now = datetime.now(timezone.utc)
    centre = Source(
        source_id=uuid4(),
        ra=179.9,
        dec=0.0,
        first_seen=now,
        last_seen=now,
        status="unmatched",
        version=1,
    )
    nearby = centre.model_copy(update={"source_id": uuid4(), "ra": -180.0})
    far = centre.model_copy(update={"source_id": uuid4(), "ra": -179.7})
    inactive = centre.model_copy(
        update={"source_id": uuid4(), "ra": 179.95, "status": "noise"}
    )
    await backend.sources.create_batch([centre, nearby, far, inactive])

    matches = await backend.unassigned_sources.get_in_radius(
        ra=centre.ra,
        dec=centre.dec,
        radius_arcmin=10.0,
        status="unmatched",
    )

    assert [source.source_id for source in matches] == [
        centre.source_id,
        nearby.source_id,
    ]
    for ra, dec, radius in [(float("inf"), 0, 1), (0, 91, 1), (0, 0, float("nan"))]:
        with pytest.raises(ValueError):
            await backend.unassigned_sources.get_in_radius(
                ra=ra, dec=dec, radius_arcmin=radius
            )

    for source in (centre, nearby, far, inactive):
        await backend.unassigned_sources.delete(source.source_id)


@pytest.mark.parametrize(
    ("flux_mode", "cutout_mode"),
    [
        ("json", "text"),
        ("unnest", "json"),
        ("csv", "csv"),
        ("parquet-csv", "rowwise"),
        ("parquet-duckdb", "json"),
    ],
)
@pytest.mark.asyncio(loop_scope="session")
async def test_mixed_assignment_upload(backend, flux_mode, cutout_mode):
    """A batch can contain both catalog photometry and candidate detections."""
    now = datetime.now(timezone.utc)
    source = Source(ra=12.5, dec=-34.5)
    await backend.sources.create(source)
    candidate_id = await backend.sources.create(Source(ra=source.ra, dec=source.dec))
    assigned = FluxMeasurement(
        measurement_id=uuid4(),
        source_id=source.source_id,
        frequency=30,
        module="i1",
        time=now,
        ra=source.ra,
        dec=source.dec,
        ra_uncertainty=None,
        dec_uncertainty=None,
        flux=1.25,
        flux_err=0.5,
    )
    candidate = assigned.model_copy(
        update={
            "measurement_id": uuid4(),
            "source_id": candidate_id,
            "assignment": PhotometryAssignment.UNASSIGNED,
        }
    )
    catalog = [assigned] + [
        assigned.model_copy(update={"measurement_id": uuid4(), "assignment": state})
        for state in (PhotometryAssignment.ASSIGNED, PhotometryAssignment.DETACHED)
    ]
    noise = candidate.model_copy(
        update={"measurement_id": uuid4(), "assignment": PhotometryAssignment.NOISE}
    )
    observations = [*catalog, candidate, noise]
    if flux_mode.startswith("parquet-"):
        rows = [row.model_dump(mode="json", exclude={"extra"}) for row in observations]
        upload = BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), upload)
        upload.seek(0)
        await backend.fluxes.ingest_dataframe(
            upload, flux_mode.removeprefix("parquet-")
        )
    else:
        await backend.fluxes.create_batch(observations, flux_mode)
    review = await backend.unassigned_sources.get(candidate_id)
    assert review.status == "unmatched"
    assert review.first_seen == review.last_seen == now
    cutouts = [
        Cutout(
            measurement_id=row.measurement_id,
            source_id=row.source_id,
            frequency=row.frequency,
            module=row.module,
            time=row.time,
            units="mJy",
            data=[[row.flux]],
            assignment=row.assignment,
        )
        for row in observations
    ]
    await backend.cutouts.create_batch(cutouts, cutout_mode)

    stored = await backend.fluxes.get_all_for_source(source.source_id)
    assert {row.measurement_id: row.assignment for row in stored} == {
        row.measurement_id: row.assignment for row in catalog
    }
    assert await backend.fluxes.get_all_for_source(candidate_id) == []
    pending = await backend.unassigned_fluxes.get_for_source(candidate_id)
    assert {row.measurement_id: row.assignment for row in pending} == {
        candidate.measurement_id: PhotometryAssignment.UNASSIGNED,
        noise.measurement_id: PhotometryAssignment.NOISE,
    }
    catalog_cutouts = await backend.cutouts.retrieve_cutouts_for_source(
        source.source_id
    )
    assert {row.measurement_id: row.assignment for row in catalog_cutouts} == {
        row.measurement_id: row.assignment for row in catalog
    }
    review_cutouts = await backend.cutouts.retrieve_cutouts_for_source(
        candidate_id, unassigned=True
    )
    assert {row.measurement_id: row.assignment for row in review_cutouts} == {
        row.measurement_id: row.assignment for row in pending
    }

    for cutout in cutouts:
        await backend.cutouts.delete(cutout.measurement_id)
    for row in catalog:
        if row.assignment == PhotometryAssignment.ASSIGNED:
            await backend.unassigned_fluxes.delete(row.measurement_id)
        await backend.fluxes.delete(row.measurement_id)
    await backend.unassigned_fluxes.delete(candidate.measurement_id)
    await backend.unassigned_fluxes.delete(noise.measurement_id)
    await backend.sources.delete(source.source_id)
    await backend.unassigned_sources.delete(candidate_id)
    await backend.sources.delete(candidate_id)
