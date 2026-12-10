"""Unassigned-source review workflow coverage for every backend."""

import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from psycopg.errors import ForeignKeyViolation, UniqueViolation
from pydantic import ValidationError

from lightcurvedb.models import (
    CandidateReviewConflictError,
    Cutout,
    FluxMeasurement,
    HistoricalExtractionUnavailableError,
    PhotometryAssignment,
    Source,
    UnassignedFluxMeasurement,
    UnassignedSource,
    UnassignedSourceMetadata,
)
from lightcurvedb.models.exceptions import (
    CatalogConflict,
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
from lightcurvedb.storage.postgres.flux import PostgresFluxMeasurementStorage
from lightcurvedb.storage.postgres.historical_extraction import (
    PostgresHistoricalExtractionStorage,
)


@pytest_asyncio.fixture(loop_scope="session")
async def created_source_ids(backend):
    """Remove temporary canonical sources from the session-scoped backend."""
    source_ids = []
    yield source_ids
    for source_id in source_ids:
        async with backend.sources.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM historical_extraction_runs WHERE source_id = %s",
                (source_id,),
            )
            await cursor.execute(
                "DELETE FROM cutouts WHERE source_id = %s", (source_id,)
            )
            await cursor.execute(
                "DELETE FROM flux_measurements WHERE source_id = %s", (source_id,)
            )
            await cursor.execute(
                "DELETE FROM sources WHERE source_id = %s", (source_id,)
            )


async def _create_candidate(backend, *, source_id, now, instrument):
    source = UnassignedSource(
        source_id=source_id,
        ra=12.5,
        dec=-34.5,
        first_seen=now,
        last_seen=now,
    )
    await backend.unassigned_sources.create(source)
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
    return source, measurement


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
    assert accepted.source_id == accepted.canonical_source_id == source.source_id
    assert accepted.outcome == "novel"
    assert accepted.historical_extraction_id is None
    assert reviewed_source.status == "novel"
    assert reviewed_source.reviewed_by == "test-reviewer"
    assert reviewed_source.review_metadata is None
    catalog_source = await backend.sources.get(accepted.source_id)
    assert catalog_source.name == "CrossMatcher test source"

    await backend.sources.delete(accepted.source_id)
    with pytest.raises(SourceNotFoundException):
        await backend.sources.get(accepted.source_id)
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


@pytest.mark.asyncio(loop_scope="session")
async def test_terminal_decision_allows_an_empty_candidate(backend):
    now = datetime.now(UTC)
    source = UnassignedSource(
        source_id=uuid4(),
        ra=12.5,
        dec=-34.5,
        first_seen=now,
        last_seen=now,
        extra=UnassignedSourceMetadata(reference_name="blind search"),
    )
    await backend.unassigned_sources.create(source)
    catalog = Source(source_id=source.source_id, ra=source.ra, dec=source.dec)
    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, UniqueViolation)):
        await backend.sources.create(catalog)
    with pytest.raises(SourceNotFoundException):
        await backend.sources.get(source.source_id)
    assert await backend.sources.fixed_sources(source_id=source.source_id) == []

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
    assert review.status == "external_match" and review.extra == source.extra
    assert review.review_metadata == {
        "external_evidence": evidence.model_dump(mode="json")
    }

    await backend.sources.delete(source_id=decision.source_id)
    assert await backend.sources.fixed_sources(source_id=source.source_id) == []
    assert await backend.unassigned_sources.get(source.source_id) == review
    await backend.unassigned_sources.delete(source.source_id)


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
        await backend.unassigned_sources.create(candidate)
    await backend.cutouts.delete(flux.measurement_id)
    await backend.fluxes.delete(catalog_measurement.measurement_id)
    await backend.fluxes.delete(flux.measurement_id)
    with pytest.raises((CatalogConflict, sqlite3.IntegrityError, ForeignKeyViolation)):
        await backend.sources.delete(flux.source_id)
    await backend.cutouts.delete(noise.measurement_id)
    await backend.unassigned_fluxes.delete(noise.measurement_id)
    await backend.sources.delete(flux.source_id)


@pytest.mark.parametrize("outcome", ["noise", "external_match"])
def test_only_novel_reviews_can_queue_historical_extraction(outcome):
    with pytest.raises(ValidationError, match="requires a novel source decision"):
        CandidateDecisionCommand(
            source_id=uuid4(),
            expected_version=1,
            outcome=outcome,
            reviewer="test-reviewer",
            queue_historical_extraction=True,
        )


@pytest.mark.asyncio(loop_scope="session")
async def test_novel_decision_can_queue_historical_extraction(
    backend, created_source_ids
):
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

    result = await backend.unassigned_sources.decide(command)
    if result.canonical_source_id is not None:
        created_source_ids.append(result.canonical_source_id)
    assert result.historical_extraction_id is not None
    run = await storage.get_run(result.historical_extraction_id)
    assert run is not None
    assert run.source_id == result.canonical_source_id == source.source_id
    assert run.status == "queued"
    assert run.created_at == run.updated_at
    assert (await backend.fluxes.get(measurement.measurement_id)).source_id == (
        run.source_id
    )
    reviewed = await backend.unassigned_sources.get(source.source_id)
    cutout = await backend.cutouts.retrieve_cutout(
        source.source_id, measurement.measurement_id
    )
    assert cutout.assignment == PhotometryAssignment.ASSIGNED
    assert reviewed.review_metadata["historical_extraction_id"] == str(
        run.extraction_id
    )

    with pytest.raises(CandidateReviewConflictError):
        await backend.unassigned_sources.decide(command)
    assert [
        r for r in await storage.list_runs("queued") if r.source_id == run.source_id
    ] == [run]

    with pytest.raises(ValueError, match="Cannot change extraction status"):
        await storage.update_status(run, "completed")

    first, second = await asyncio.gather(
        storage.update_status(run, "running"), storage.update_status(run, "running")
    )
    assert (first is None) != (second is None)
    running = first or second
    assert running.updated_at > run.updated_at

    failed = await storage.update_status(
        running, "failed", last_error="Slurm job failed"
    )
    assert failed is not None
    assert failed.last_error == "Slurm job failed"
    queued_again = await storage.update_status(failed, "queued")
    assert queued_again is not None
    assert queued_again.last_error is None
    retry = await storage.update_status(queued_again, "running")
    assert retry is not None

    assert await storage.update_status(running, "completed") is None
    completed = await storage.update_status(retry, "completed")
    assert completed is not None
    assert completed.status == "completed"
    assert await storage.get_run(run.extraction_id) == completed


@pytest.mark.asyncio(loop_scope="session")
async def test_map_photometry_retry_preserves_measurement_and_cutout(
    backend, created_source_ids
):
    fluxes = backend.fluxes
    if not isinstance(fluxes, PostgresFluxMeasurementStorage):
        pytest.skip("Requires a transactional map photometry writer")

    now = datetime.now(UTC)
    instrument = (await backend.instruments.get_all())[0]
    source_id = await backend.sources.create(Source(ra=12.5, dec=-34.5))
    created_source_ids.append(source_id)
    key = MapPhotometryKey(
        map_id=uuid4(),
        map_type="depth1_map",
        mapcat_catalog="lat-depth1",
        photometry_product="forced",
    )
    live = FluxMeasurement(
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
    retry = live.model_copy(
        update={"measurement_id": uuid4(), "time": live.time + timedelta(seconds=1)}
    )
    cutout = Cutout(
        time=live.time,
        units="Jy",
        data=[[1.0]],
        frequency=live.frequency,
        module=live.module,
    )
    live_id, retry_id = await asyncio.gather(
        fluxes.create_for_map(live, cutout=cutout),
        fluxes.create_for_map(retry, cutout=cutout),
    )
    assert live_id == retry_id
    assert (await fluxes.get(live_id)).map_photometry_key == key
    assert len(await fluxes.get_all_for_source(source_id)) == 1
    async with fluxes.cursor() as cursor:
        await cursor.execute(
            "SELECT measurement_id FROM cutouts WHERE source_id = %s", (source_id,)
        )
        assert await cursor.fetchall() == [(live_id,)]

    # The legacy Timescale exposure key must not collapse separate map products.
    other_key = key.model_copy(update={"photometry_product": "alternate"})
    other = live.model_copy(
        update={
            "measurement_id": uuid4(),
            "extra": MeasurementMetadata(**other_key.model_dump(mode="json")),
        }
    )
    assert await fluxes.create_for_map(other) == other.measurement_id
    assert (await fluxes.get(other.measurement_id)).map_photometry_key == other_key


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
    source_id = None
    extraction_id = None

    async def fail_enqueue(cursor, **kwargs):
        nonlocal source_id, extraction_id
        source_id = kwargs["source_id"]
        extraction_id = await enqueue(cursor, **kwargs)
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

    assert source_id is not None
    assert extraction_id is not None
    assert await storage.get_run(extraction_id) is None
    assert (await backend.unassigned_sources.get(source.source_id)).status == (
        "unmatched"
    )
    with pytest.raises(SourceNotFoundException):
        await backend.sources.get(source_id)
    with pytest.raises(FluxMeasurementNotFoundException):
        await backend.fluxes.get(measurement.measurement_id)
