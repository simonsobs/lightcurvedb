"""Unassigned-source review workflow coverage for every backend."""

import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from psycopg.errors import ForeignKeyViolation, UniqueViolation
from pydantic import ValidationError

from lightcurvedb.models import (
    CandidateReviewConflictError,
    Cutout,
    FluxMeasurement,
    HistoricalExtractionUnavailableError,
    PhotometryAssignment,
    Source,
    SourceMetadata,
    UnassignedFluxMeasurement,
)
from lightcurvedb.models.exceptions import (
    CatalogConflict,
    CutoutNotFoundException,
    FluxMeasurementNotFoundException,
    SourceNotFoundException,
    UnassignedFluxMeasurementNotFoundException,
    UnassignedSourceNotFoundException,
)
from lightcurvedb.models.flux import MapPhotometryKey, MeasurementMetadata
from lightcurvedb.models.review import (
    CandidateDecisionCommand,
    CandidateMergeCommand,
    ExternalMatchEvidence,
)
from lightcurvedb.storage.parquet.flux import PandasFluxMeasurementStorage
from lightcurvedb.storage.postgres.historical_extraction import (
    PostgresHistoricalExtractionStorage,
)
from lightcurvedb.storage.timescale.cutout import TimescaleCutoutStorage


async def _create_candidate(backend, *, source_id, now, instrument):
    source = Source(source_id=source_id, ra=12.5, dec=-34.5)
    await backend.sources.create(source)
    measurement = UnassignedFluxMeasurement(
        measurement_id=uuid4(),
        source_id=source_id,
        frequency=instrument.frequency,
        module=instrument.module,
        time=now,
        ra=source.ra,
        dec=source.dec,
        ra_uncertainty=0.01,
        dec_uncertainty=0.01,
        flux=1.5,
        flux_err=0.2,
        flags=0x80000001,
        flag_overrides=0x80000000,
    )
    await backend.unassigned_fluxes.create(measurement)
    await backend.cutouts.create(
        Cutout(
            source_id=source_id,
            measurement_id=measurement.measurement_id,
            frequency=measurement.frequency,
            module=measurement.module,
            time=measurement.time,
            units="mJy",
            data=[[1.5, 0.25]],
            assignment=PhotometryAssignment.UNASSIGNED,
            flags=0xFFFFFFFF,
            flag_overrides=1,
        )
    )
    return await backend.unassigned_sources.get(source_id), measurement


@pytest.mark.parametrize("outcome", ["noise", "external_match"])
def test_only_novel_reviews_can_queue_extraction(outcome):
    with pytest.raises(ValidationError, match="requires a novel source decision"):
        CandidateDecisionCommand(
            source_id=uuid4(),
            expected_version=1,
            outcome=outcome,
            reviewer="test-reviewer",
            queue_historical_extraction=True,
        )


@pytest.mark.asyncio(loop_scope="session")
async def test_novel_decision_queues_extraction_for_original_source(backend):
    now = datetime.now(UTC)
    instrument = (await backend.instruments.get_all())[0]
    source, measurement = await _create_candidate(
        backend, source_id=uuid4(), now=now, instrument=instrument
    )
    command = CandidateDecisionCommand(
        source_id=source.source_id,
        expected_version=1,
        outcome="novel",
        reviewer="test-reviewer",
        novel_name="Historical extraction target",
        queue_historical_extraction=True,
    )
    storage = backend.historical_extractions

    if storage is None:
        with pytest.raises(HistoricalExtractionUnavailableError):
            await backend.unassigned_sources.decide(command)
        assert (await backend.unassigned_sources.get(source.source_id)).status == (
            "unmatched"
        )
        return

    decision = await backend.unassigned_sources.decide(command)
    run = await storage.get_run(decision.historical_extraction_id)
    assert run is not None
    assert run.source_id == decision.source_id == source.source_id
    assert run.status == "queued"
    assert (await backend.fluxes.get(measurement.measurement_id)).assignment == (
        PhotometryAssignment.ASSIGNED
    )
    reviewed = await backend.unassigned_sources.get(source.source_id)
    assert reviewed.review_metadata["historical_extraction_id"] == str(
        run.extraction_id
    )

    with pytest.raises(CandidateReviewConflictError):
        await backend.unassigned_sources.decide(command)

    claims = await asyncio.gather(
        storage.update_status(run, "running"), storage.update_status(run, "running")
    )
    (running,) = [claim for claim in claims if claim is not None]
    failed = await storage.update_status(running, "failed", last_error="Worker failed")
    assert failed.last_error == "Worker failed"
    queued_again = await storage.update_status(failed, "queued")
    assert queued_again.last_error is None
    retry = await storage.update_status(queued_again, "running")
    assert await storage.update_status(running, "completed") is None
    completed = await storage.update_status(retry, "completed")
    assert completed.status == "completed"
    assert await storage.get_run(run.extraction_id) == completed


@pytest.mark.asyncio(loop_scope="session")
async def test_resumed_observations_preserve_reviewed_values(backend):
    instrument = (await backend.instruments.get_all())[0]
    source, measurement = await _create_candidate(
        backend, source_id=uuid4(), now=datetime.now(UTC), instrument=instrument
    )
    cutout = await backend.cutouts.retrieve_cutout(
        source.source_id, measurement.measurement_id, unassigned=True
    )
    if isinstance(backend.fluxes, PandasFluxMeasurementStorage):
        with pytest.raises(ValueError, match="require a SQL backend"):
            await backend.fluxes.create_batch([measurement], resume=True)
        with pytest.raises(ValueError, match="require a SQL backend"):
            await backend.cutouts.create_batch([cutout], resume=True)
        return

    await backend.unassigned_sources.decide(
        CandidateDecisionCommand(
            source_id=source.source_id,
            expected_version=1,
            outcome="novel",
            reviewer="test-reviewer",
            novel_name="ACT retry target",
        )
    )
    new_measurement = measurement.model_copy(update={"measurement_id": uuid4()})
    new_cutout = cutout.model_copy(
        update={"measurement_id": new_measurement.measurement_id}
    )
    await backend.fluxes.create_batch([measurement, new_measurement], resume=True)
    await backend.cutouts.create_batch([cutout, new_cutout], resume=True)

    assert (await backend.fluxes.get(measurement.measurement_id)).assignment == (
        PhotometryAssignment.ASSIGNED
    )
    inserted = await backend.unassigned_fluxes.get(new_measurement.measurement_id)
    assert inserted.source_id == source.source_id
    assert inserted.assignment == PhotometryAssignment.UNASSIGNED
    stored_cutouts = await backend.cutouts.retrieve_cutouts_for_source(
        source.source_id, unassigned=True
    )
    assert {row.measurement_id: row.assignment for row in stored_cutouts} == {
        measurement.measurement_id: PhotometryAssignment.ASSIGNED,
        new_measurement.measurement_id: PhotometryAssignment.UNASSIGNED,
    }

    missing_source = new_measurement.model_copy(
        update={"measurement_id": uuid4(), "source_id": uuid4()}
    )
    with pytest.raises((ForeignKeyViolation, sqlite3.IntegrityError)):
        await backend.fluxes.create_batch([missing_source], resume=True)


@pytest.mark.parametrize("outcome", ["unmatched", "novel", "noise", "merged"])
@pytest.mark.asyncio(loop_scope="session")
async def test_resume_cutout_uses_current_flux_identity(backend, outcome):
    if isinstance(backend.fluxes, PandasFluxMeasurementStorage):
        pytest.skip("Resume requires a SQL backend")

    now = datetime.now(timezone(timedelta(hours=-4)))
    instrument = (await backend.instruments.get_all())[0]
    source, measurement = await _create_candidate(
        backend, source_id=uuid4(), now=now, instrument=instrument
    )
    cutout = await backend.cutouts.retrieve_cutout(
        source.source_id, measurement.measurement_id, unassigned=True
    )
    await backend.cutouts.delete(cutout.measurement_id)
    cutout = cutout.model_copy(update={"time": now})
    source_id = source.source_id
    expected_assignment = PhotometryAssignment.UNASSIGNED

    if outcome == "merged":
        target, _ = await _create_candidate(
            backend, source_id=uuid4(), now=now, instrument=instrument
        )
        await backend.unassigned_sources.merge(
            CandidateMergeCommand(
                source_id=source_id,
                target_source_id=target.source_id,
                expected_version=source.version,
                reviewer="test-reviewer",
            )
        )
        source_id = target.source_id
    elif outcome in ("novel", "noise"):
        await backend.unassigned_sources.decide(
            CandidateDecisionCommand(
                source_id=source_id,
                expected_version=source.version,
                outcome=outcome,
                reviewer="test-reviewer",
                novel_name="ACT replay target" if outcome == "novel" else None,
            )
        )
        expected_assignment = (
            PhotometryAssignment.ASSIGNED
            if outcome == "novel"
            else PhotometryAssignment.NOISE
        )

    await backend.fluxes.create_batch([measurement], resume=True)
    await backend.cutouts.create_batch([cutout], resume=True)

    flux = await backend.unassigned_fluxes.get(measurement.measurement_id)
    restored = await backend.cutouts.retrieve_cutout(
        source_id, measurement.measurement_id, unassigned=True
    )
    assert restored.source_id == flux.source_id == source_id
    assert restored.assignment == flux.assignment == expected_assignment
    assert restored.time == flux.time == now
    assert restored.data == cutout.data


@pytest.mark.asyncio(loop_scope="session")
async def test_resume_cutouts_rolls_back_when_flux_is_missing(backend):
    if isinstance(backend.fluxes, PandasFluxMeasurementStorage):
        pytest.skip("Resume requires a SQL backend")

    instrument = (await backend.instruments.get_all())[0]
    source, measurement = await _create_candidate(
        backend, source_id=uuid4(), now=datetime.now(UTC), instrument=instrument
    )
    cutout = await backend.cutouts.retrieve_cutout(
        source.source_id, measurement.measurement_id, unassigned=True
    )
    await backend.cutouts.delete(cutout.measurement_id)
    if isinstance(backend.cutouts, TimescaleCutoutStorage):
        unmatched = cutout.model_copy(
            update={"time": cutout.time + timedelta(seconds=1)}
        )
    else:
        unmatched = cutout.model_copy(update={"measurement_id": uuid4()})

    with pytest.raises(
        ValueError, match=f"No matching flux.*{unmatched.measurement_id}"
    ):
        await backend.cutouts.create_batch([cutout, unmatched], resume=True)
    with pytest.raises(CutoutNotFoundException):
        await backend.cutouts.retrieve_cutout(
            cutout.source_id, cutout.measurement_id, unassigned=True
        )


@pytest.mark.asyncio(loop_scope="session")
async def test_historical_queue_failure_rolls_back_review(backend, monkeypatch):
    storage = backend.historical_extractions
    if storage is None:
        pytest.skip("Requires a transactional backend")

    now = datetime.now(UTC)
    instrument = (await backend.instruments.get_all())[0]
    source, measurement = await _create_candidate(
        backend, source_id=uuid4(), now=now, instrument=instrument
    )
    enqueue = PostgresHistoricalExtractionStorage.enqueue_with_cursor
    extraction_id = None

    async def fail_enqueue(cursor, *, source_id):
        nonlocal extraction_id
        extraction_id = await enqueue(cursor, source_id=source_id)
        raise RuntimeError("simulated queue failure")

    monkeypatch.setattr(
        PostgresHistoricalExtractionStorage,
        "enqueue_with_cursor",
        staticmethod(fail_enqueue),
    )
    with pytest.raises(RuntimeError, match="simulated queue failure"):
        await backend.unassigned_sources.decide(
            CandidateDecisionCommand(
                source_id=source.source_id,
                expected_version=1,
                outcome="novel",
                reviewer="test-reviewer",
                novel_name="Rolled back target",
                queue_historical_extraction=True,
            )
        )

    assert extraction_id is not None
    assert await storage.get_run(extraction_id) is None
    assert (
        await backend.unassigned_sources.get(source.source_id)
    ).status == "unmatched"
    pending = await backend.unassigned_fluxes.get(measurement.measurement_id)
    assert pending.assignment == PhotometryAssignment.UNASSIGNED


@pytest.mark.asyncio(loop_scope="session")
async def test_map_photometry_retry_preserves_measurement_and_cutout(backend):
    if backend.historical_extractions is None:
        pytest.skip("Requires a transactional map photometry writer")

    now = datetime.now(UTC)
    instrument = (await backend.instruments.get_all())[0]
    source_id = await backend.sources.create(Source(ra=12.5, dec=-34.5))
    key = MapPhotometryKey(
        map_id=uuid4(),
        map_type="depth1_map",
        mapcat_catalog="default",
        photometry_product="forced",
    )
    measurement = FluxMeasurement(
        measurement_id=uuid4(),
        source_id=source_id,
        frequency=instrument.frequency,
        module=instrument.module,
        time=now,
        ra=12.5,
        dec=-34.5,
        ra_uncertainty=0.01,
        dec_uncertainty=0.01,
        flux=1.5,
        flux_err=0.2,
        extra=MeasurementMetadata(**key.model_dump(mode="json")),
    )
    retry = measurement.model_copy(
        update={"measurement_id": uuid4(), "time": now + timedelta(seconds=1)}
    )
    cutout = Cutout(
        time=now,
        units="Jy",
        data=[[1.5, 1e-80]],
        frequency=measurement.frequency,
        module=measurement.module,
    )

    fluxes = backend.fluxes
    original_id, retry_id = await asyncio.gather(
        fluxes.create_for_map(measurement, cutout=cutout),
        fluxes.create_for_map(retry, cutout=cutout),
    )

    assert original_id == retry_id
    (stored,) = await fluxes.get_all_for_source(source_id)
    (stored_cutout,) = await backend.cutouts.retrieve_cutouts_for_source(source_id)
    assert stored.map_photometry_key == key
    assert stored.measurement_id == stored_cutout.measurement_id == original_id
    assert stored.time == stored_cutout.time
    assert stored_cutout.data == [[1.5, 0.0]]

    other_key = key.model_copy(update={"photometry_product": "alternate"})
    other_product = measurement.model_copy(
        update={
            "measurement_id": uuid4(),
            "time": stored.time,
            "extra": MeasurementMetadata(**other_key.model_dump(mode="json")),
        }
    )
    other_id = await fluxes.create(other_product)
    assert other_id == other_product.measurement_id
    observations = await fluxes.get_all_for_source(source_id)
    assert {
        observation.measurement_id: observation.map_photometry_key
        for observation in observations
    } == {original_id: key, other_id: other_key}


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.asyncio(loop_scope="session")
async def test_map_photometry_reuses_forced_provenance_from_batch(backend, resume):
    if backend.historical_extractions is None:
        pytest.skip("Requires a transactional map photometry writer")

    now = datetime.now(UTC)
    instrument = (await backend.instruments.get_all())[0]
    source_id = await backend.sources.create(Source(ra=12.5, dec=-34.5))
    extra = {
        "map_id": uuid4().hex.upper(),
        "map_type": "depth1_map",
        "mapcat_catalog": " default ",
        "photometry_product": "forced",
    }
    legacy = FluxMeasurement(
        measurement_id=uuid4(),
        source_id=source_id,
        frequency=instrument.frequency,
        module=instrument.module,
        time=now,
        ra=12.5,
        dec=-34.5,
        ra_uncertainty=0.01,
        dec_uncertainty=0.01,
        flux=1.5,
        flux_err=0.2,
        extra=MeasurementMetadata(**extra),
    )
    malformed = legacy.model_copy(
        update={
            "measurement_id": uuid4(),
            "time": now - timedelta(seconds=2),
            "extra": MeasurementMetadata(**{**extra, "map_id": "invalid"}),
        }
    )
    detection = legacy.model_copy(
        update={
            "measurement_id": uuid4(),
            "time": now - timedelta(seconds=1),
            "assignment": PhotometryAssignment.UNASSIGNED,
        }
    )
    second_detection = detection.model_copy(update={"measurement_id": uuid4()})
    fluxes = backend.fluxes
    batch = [malformed, detection, second_detection, legacy]
    catalog_measurements = {malformed.measurement_id, legacy.measurement_id}
    map_keys = {}
    key = MapPhotometryKey.model_validate(extra)
    if resume:
        second_key = key.model_copy(update={"map_id": uuid4()})
        second_map = legacy.model_copy(
            update={
                "measurement_id": uuid4(),
                "extra": MeasurementMetadata(**second_key.model_dump(mode="json")),
            }
        )
        batch.append(second_map)
        catalog_measurements.add(second_map.measurement_id)
        map_keys = {legacy.measurement_id: key, second_map.measurement_id: second_key}

    await fluxes.create_batch(batch, bulk_insert_mode="json", resume=resume)
    if resume:
        await fluxes.create_batch(batch, resume=True)

    async with fluxes.cursor() as cur:
        await cur.execute(
            """SELECT measurement_id, map_id, map_type, mapcat_catalog, photometry_product
               FROM flux_measurements WHERE source_id = %s AND map_id IS NOT NULL""",
            (source_id,),
        )
        assert {
            measurement_id: MapPhotometryKey(
                map_id=map_id,
                map_type=map_type,
                mapcat_catalog=catalog,
                photometry_product=product,
            )
            async for measurement_id, map_id, map_type, catalog, product in cur
        } == map_keys

    assert {
        observation.measurement_id
        for observation in await backend.unassigned_fluxes.get_for_source(source_id)
    } == {detection.measurement_id, second_detection.measurement_id}

    retry = legacy.model_copy(
        update={
            "measurement_id": uuid4(),
            "extra": MeasurementMetadata(**key.model_dump(mode="json")),
        }
    )
    assert await fluxes.create_for_map(retry) == legacy.measurement_id
    assert {
        observation.measurement_id
        for observation in await fluxes.get_all_for_source(source_id)
    } == catalog_measurements


@pytest.mark.asyncio(loop_scope="session")
async def test_merge_reparents_measurements_and_records_metadata(backend):
    now = datetime.now(UTC)
    instrument = (await backend.instruments.get_all())[0]
    source, measurement = await _create_candidate(
        backend,
        source_id=uuid4(),
        now=now,
        instrument=instrument,
    )
    target, target_measurement = await _create_candidate(
        backend,
        source_id=uuid4(),
        now=now,
        instrument=instrument,
    )
    command = CandidateMergeCommand(
        source_id=source.source_id,
        target_source_id=target.source_id,
        expected_version=1,
        reviewer="test-reviewer",
        reason="same object",
    )

    merged = await backend.unassigned_sources.merge(command)

    assert merged.source_id == source.source_id
    reviewed_source = await backend.unassigned_sources.get(source.source_id)
    assert reviewed_source.status == "merged"
    assert reviewed_source.reviewed_by == "test-reviewer"
    assert reviewed_source.review_metadata == {
        "target_source_id": str(target.source_id),
        "reason": "same object",
    }
    assert (await backend.unassigned_sources.get(target.source_id)).version == 2
    target_measurements = await backend.unassigned_fluxes.get_for_source(
        target.source_id
    )
    assert {item.measurement_id for item in target_measurements} == {
        measurement.measurement_id,
        target_measurement.measurement_id,
    }
    old_cutouts = await backend.cutouts.retrieve_cutouts_for_source(
        source.source_id, unassigned=True
    )
    assert old_cutouts == []
    cutouts = await backend.cutouts.retrieve_cutouts_for_source(
        target.source_id, unassigned=True
    )
    assert {cutout.measurement_id for cutout in cutouts} == {
        measurement.measurement_id,
        target_measurement.measurement_id,
    }
    assert all(
        cutout.assignment == PhotometryAssignment.UNASSIGNED for cutout in cutouts
    )
    with pytest.raises(CandidateReviewConflictError):
        await backend.unassigned_sources.merge(command)


@pytest.mark.asyncio(loop_scope="session")
async def test_terminal_decisions_materialize_directly_and_retain_metadata(backend):
    now = datetime.now(UTC)
    instrument = (await backend.instruments.get_all())[0]
    noise_source, noise_measurement = await _create_candidate(
        backend,
        source_id=uuid4(),
        now=now,
        instrument=instrument,
    )
    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, ForeignKeyViolation)):
        await backend.unassigned_fluxes.delete(noise_measurement.measurement_id)
    pending = await backend.unassigned_fluxes.get(noise_measurement.measurement_id)
    assert pending == noise_measurement

    noise = await backend.unassigned_sources.decide(
        CandidateDecisionCommand(
            source_id=noise_source.source_id,
            expected_version=1,
            outcome="noise",
            reviewer="test-reviewer",
        )
    )
    source, measurement = await _create_candidate(
        backend,
        source_id=uuid4(),
        now=now + timedelta(days=1),
        instrument=instrument,
    )
    accepted = await backend.unassigned_sources.decide(
        CandidateDecisionCommand(
            source_id=source.source_id,
            expected_version=1,
            outcome="novel",
            reviewer="test-reviewer",
            novel_name="CrossMatcher test source",
        )
    )

    assert noise.source_id == noise_source.source_id
    noise_review = await backend.unassigned_sources.get(noise.source_id)
    assert noise_review.status == "noise"
    assert noise_review.review_metadata is None
    rejected = await backend.unassigned_fluxes.get(noise_measurement.measurement_id)
    assert rejected.assignment == PhotometryAssignment.NOISE
    rejected_image = await backend.cutouts.retrieve_cutout(
        noise_source.source_id, noise_measurement.measurement_id, unassigned=True
    )
    assert rejected_image.assignment == PhotometryAssignment.NOISE
    with pytest.raises(FluxMeasurementNotFoundException):
        await backend.fluxes.get(noise_measurement.measurement_id)
    noise_cutouts = await backend.cutouts.retrieve_cutouts_for_source(
        noise_source.source_id
    )
    assert noise_cutouts == []
    assert await backend.analysis.get_source_statistics(noise_source.source_id) == {}
    reviewed_source = await backend.unassigned_sources.get(source.source_id)
    assert accepted.model_dump() == {"source_id": source.source_id, "outcome": "novel"}
    assert reviewed_source.status == "novel"
    assert reviewed_source.reviewed_by == "test-reviewer"
    assert reviewed_source.review_metadata is None
    catalog_source = await backend.sources.get(accepted.source_id)
    assert catalog_source.name == "CrossMatcher test source"
    await backend.sources.update(catalog_source)
    assert await backend.unassigned_sources.get(accepted.source_id) == reviewed_source

    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, ForeignKeyViolation)):
        await backend.sources.delete(accepted.source_id)
    assert await backend.sources.get(accepted.source_id) == catalog_source
    assert await backend.unassigned_sources.get(accepted.source_id) == reviewed_source
    catalog_measurement = await backend.fluxes.get(measurement.measurement_id)
    assert catalog_measurement.source_id == accepted.source_id
    assert catalog_measurement.flags == measurement.flags
    assert catalog_measurement.flag_overrides == measurement.flag_overrides
    assert catalog_measurement.assignment == PhotometryAssignment.ASSIGNED
    (entry,) = await backend.unassigned_fluxes.get_for_source(source.source_id)
    assert entry.measurement_id == measurement.measurement_id
    assert entry.source_id == source.source_id
    assert entry.assignment == PhotometryAssignment.ASSIGNED
    cutout = await backend.cutouts.retrieve_cutout(
        accepted.source_id, measurement.measurement_id
    )
    assert cutout.data == [[1.5, 0.25]]
    assert (cutout.flags, cutout.flag_overrides) == (0xFFFFFFFF, 1)
    assert cutout.assignment == PhotometryAssignment.ASSIGNED
    assert (
        await backend.cutouts.retrieve_cutout(
            source.source_id, measurement.measurement_id, unassigned=True
        )
        == cutout
    )

    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, ForeignKeyViolation)):
        await backend.fluxes.delete(measurement.measurement_id)
    await backend.cutouts.delete(measurement.measurement_id)
    await backend.fluxes.delete(measurement_id=measurement.measurement_id)
    with pytest.raises(FluxMeasurementNotFoundException):
        await backend.fluxes.get(measurement.measurement_id)
    restored = await backend.unassigned_fluxes.get(measurement.measurement_id)
    assert restored == measurement
    await backend.unassigned_fluxes.delete(measurement.measurement_id)
    with pytest.raises(UnassignedFluxMeasurementNotFoundException):
        await backend.unassigned_fluxes.get(measurement.measurement_id)
    await backend.sources.delete(accepted.source_id)
    with pytest.raises(SourceNotFoundException):
        await backend.sources.get(accepted.source_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_terminal_decision_allows_an_empty_candidate(backend):
    now = datetime.now(UTC)
    source = Source(
        source_id=uuid4(),
        ra=12.5,
        dec=-34.5,
        first_seen=now,
        last_seen=now,
        status="unmatched",
        version=1,
        extra=SourceMetadata(reference_name="blind search"),
    )
    await backend.sources.create(source)
    catalog = Source(source_id=source.source_id, ra=source.ra, dec=source.dec)
    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, UniqueViolation)):
        await backend.sources.create(catalog)
    identity = await backend.sources.get(source.source_id)
    assert identity in await backend.sources.get_all()
    assert identity in await backend.sources.get_in_bounds(12, 13, -35, -34)
    assert await backend.sources.fixed_sources(source_id=source.source_id) == [identity]
    updated = await backend.sources.update_fixed(
        source.source_id, {"monitored": True, "ra": 13.5}
    )
    assert await backend.sources.get(source.source_id) == updated
    review = await backend.unassigned_sources.get(source.source_id)
    assert review == updated
    assert review.ra == 13.5

    evidence = ExternalMatchEvidence(identifier="J0050−3430", queried_at=now)
    decision = await backend.unassigned_sources.decide(
        CandidateDecisionCommand(
            source_id=source.source_id,
            expected_version=1,
            outcome="external_match",
            reviewer="test-reviewer",
            external_evidence=evidence,
        )
    )

    assert decision.source_id == source.source_id
    (catalog,) = await backend.sources.fixed_sources(source_id=source.source_id)
    assert catalog.name == evidence.identifier
    review = await backend.unassigned_sources.get(source.source_id)
    assert review.status == "external_match"
    assert review.extra == source.extra
    assert review.review_metadata == {
        "external_evidence": evidence.model_dump(mode="json")
    }

    await backend.sources.delete(source_id=decision.source_id)
    assert await backend.sources.fixed_sources(source_id=source.source_id) == []
    with pytest.raises(UnassignedSourceNotFoundException):
        await backend.unassigned_sources.get(source.source_id)


@pytest.mark.asyncio(loop_scope="session")
async def test_deleting_candidate_history_keeps_promoted_flux_and_cutout(backend):
    candidate, measurement = await _create_candidate(
        backend,
        source_id=uuid4(),
        now=datetime.now(UTC),
        instrument=(await backend.instruments.get_all())[0],
    )
    decision = await backend.unassigned_sources.decide(
        CandidateDecisionCommand(
            source_id=candidate.source_id,
            expected_version=1,
            outcome="novel",
            reviewer="test-reviewer",
            novel_name="Retained catalog photometry",
        )
    )
    catalog_measurement = measurement.model_copy(
        update={"measurement_id": uuid4(), "assignment": PhotometryAssignment.FORCED}
    )
    assert (
        await backend.fluxes.create(catalog_measurement)
        == catalog_measurement.measurement_id
    )
    (historical,) = await backend.unassigned_fluxes.get_for_source(candidate.source_id)
    assert historical.measurement_id == measurement.measurement_id
    await backend.unassigned_fluxes.delete(measurement.measurement_id)

    assert await backend.unassigned_fluxes.get_for_source(candidate.source_id) == []
    history_cutouts = await backend.cutouts.retrieve_cutouts_for_source(
        candidate.source_id, unassigned=True
    )
    assert history_cutouts == []
    flux = await backend.fluxes.get(measurement.measurement_id)
    assert flux.source_id == decision.source_id
    assert flux.assignment == PhotometryAssignment.DETACHED
    cutout = await backend.cutouts.retrieve_cutout(flux.source_id, flux.measurement_id)
    assert cutout.data == [[1.5, 0.25]]
    assert cutout.assignment == PhotometryAssignment.DETACHED

    review = await backend.unassigned_sources.get(candidate.source_id)
    review.status = "unmatched"
    await backend.unassigned_sources.replace(review)

    followup_id = uuid4()
    pending = {
        "measurement_id": followup_id,
        "assignment": PhotometryAssignment.UNASSIGNED,
    }
    await backend.unassigned_fluxes.create(measurement.model_copy(update=pending))
    await backend.cutouts.create(cutout.model_copy(update=pending))
    await backend.unassigned_sources.decide(
        CandidateDecisionCommand(
            source_id=candidate.source_id,
            expected_version=review.version,
            reviewer="test-reviewer",
            outcome="noise",
        )
    )
    await backend.unassigned_sources.delete(candidate.source_id)

    with pytest.raises(UnassignedSourceNotFoundException):
        await backend.unassigned_sources.get(candidate.source_id)
    assert (
        await backend.sources.get(candidate.source_id)
    ).name == "Retained catalog photometry"
    (noise,) = await backend.unassigned_fluxes.get_for_source(candidate.source_id)
    (noise_cutout,) = await backend.cutouts.retrieve_cutouts_for_source(
        candidate.source_id, unassigned=True
    )
    assert noise.measurement_id == noise_cutout.measurement_id == followup_id
    assert noise.assignment == noise_cutout.assignment == PhotometryAssignment.NOISE
    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, UniqueViolation)):
        await backend.sources.create(candidate)
    await backend.cutouts.delete(flux.measurement_id)
    await backend.fluxes.delete(catalog_measurement.measurement_id)
    await backend.fluxes.delete(flux.measurement_id)
    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, ForeignKeyViolation)):
        await backend.sources.delete(flux.source_id)
    await backend.cutouts.delete(noise.measurement_id)
    await backend.unassigned_fluxes.delete(noise.measurement_id)
    await backend.sources.delete(flux.source_id)
