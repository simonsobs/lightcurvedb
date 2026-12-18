import sqlite3
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from lightcurvedb.client.source import source_read_all
from lightcurvedb.models.flags import PhotometryAssignment
from lightcurvedb.models.flux import FluxMeasurement
from lightcurvedb.models.flux_filter import FluxFilter, FluxStatistic
from lightcurvedb.models.instrument import Instrument
from lightcurvedb.models.source import Source
from lightcurvedb.storage.sqlite.measurements import SQLiteFluxStorage


@pytest.mark.asyncio(loop_scope="session")
async def test_stored_archival_flux_summary_updates_on_ingest(backend):
    source = Source(name="Archival source", ra=0, dec=0, flux_mjy=600)
    missing = Source(name="No observations", ra=0, dec=0)
    await backend.sources.create_batch([source, missing])
    await backend.instruments.create(
        Instrument(
            frequency=151,
            module="pa5",
            telescope="ACT",
            instrument="ACT",
            details={"survey": "ACT"},
        )
    )

    def measurement(time, flux, **kwargs):
        return FluxMeasurement(
            measurement_id=uuid4(),
            source_id=source.source_id,
            module="pa5",
            frequency=151,
            time=datetime.fromisoformat(time).replace(tzinfo=UTC),
            ra=0,
            dec=0,
            ra_uncertainty=None,
            dec_uncertainty=None,
            flux=flux,
            flux_err=1,
            **kwargs,
        )

    await backend.fluxes.create_batch(
        [
            measurement("2019-10-09T11:59:59.999999", 500),
            measurement("2019-10-09T12:00:00", -20),
            measurement("2019-11-08T00:00:00", 0),
            measurement("2019-11-08T12:00:00", 80),
            measurement("2019-11-09T12:00:00", 999, flags=1),
            measurement(
                "2019-11-10T12:00:00",
                999,
                assignment=PhotometryAssignment.NOISE,
            ),
        ]
    )
    filters = FluxFilter(flux_frequency=151, min_flux_mjy=0, max_flux_mjy=100)

    (result,) = await source_read_all(backend, filters)
    assert result.source_id == source.source_id
    assert result.flux_mjy == 600
    assert result.properties.median_flux == {"f151": 0}
    summary = result.properties.flux_summaries["f151"]
    assert summary.window_end.isoformat() == "2019-11-08T12:00:00+00:00"
    assert summary.sample_count == 3
    assert summary.all_time_median_mjy == 40
    assert summary.all_time_sample_count == 4
    assert summary.latest_flux_mjy == 80
    for statistic, value in (
        (FluxStatistic.MEDIAN_30D, 0),
        (FluxStatistic.MEDIAN_ALL_TIME, 40),
        (FluxStatistic.LATEST, 80),
    ):
        selection = FluxFilter(
            flux_frequency=151,
            flux_statistic=statistic,
            min_flux_mjy=value,
            max_flux_mjy=value,
        )
        assert [row.source_id for row in await source_read_all(backend, selection)] == [
            source.source_id
        ]
        assert not await source_read_all(
            backend,
            selection.model_copy(
                update={"min_flux_mjy": value + 1, "max_flux_mjy": None}
            ),
        )
    listed = await source_read_all(backend)
    assert {source.source_id, missing.source_id} <= {row.source_id for row in listed}
    observed_sources = {
        row.source_id: row
        for row in await source_read_all(backend, FluxFilter(), observed_only=True)
    }
    assert missing.source_id not in observed_sources
    observed = observed_sources[source.source_id]
    assert observed.properties.median_flux == {"f151": 0}
    assert not await source_read_all(backend, FluxFilter(flux_frequency=777))

    backfill = measurement("2019-11-07T00:00:00", 100, flags=1, flag_overrides=1)
    await backend.fluxes.create(backfill)
    (result,) = await source_read_all(backend, filters)
    assert result.properties.median_flux == {"f151": 40}

    await backend.fluxes.delete(backfill.measurement_id)
    (result,) = await source_read_all(backend, filters)
    assert result.properties.median_flux == {"f151": 0}

    await backend.instruments.create(
        Instrument(
            frequency=151,
            module="pa6",
            telescope="ACT",
            instrument="ACT",
            details={"survey": "ACT"},
        )
    )
    second_array = measurement("2019-11-08T08:00:00", 100).model_copy(
        update={"module": "pa6"}
    )
    stale_array_sample = measurement("2019-10-07T00:00:00", 999).model_copy(
        update={"module": "pa6"}
    )
    await backend.fluxes.create_batch([second_array, stale_array_sample])
    (result,) = await source_read_all(backend, filters)
    assert result.properties.median_flux == {"f151": 50}
    assert result.properties.flux_summaries["f151"].sample_count == 4

    # Reads consume the stored summary and need no observation rows.
    if isinstance(backend.fluxes, SQLiteFluxStorage):
        connection = backend.fluxes.connection
        async with connection.transaction(write=False) as db:
            stored = db.execute(
                "SELECT median_mjy, dirty FROM source_band_flux_summary "
                "WHERE source_id = ? AND frequency = ?",
                (str(source.source_id), 151),
            ).fetchone()
            assert tuple(stored) == (50, 0)
            db.set_authorizer(
                lambda action, table, *_: sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and table == "flux_measurements"
                else sqlite3.SQLITE_OK
            )
            try:
                (result,) = await source_read_all(backend, filters)
                assert result.properties.median_flux == {"f151": 50}
            finally:
                db.set_authorizer(None)

    newest = measurement("2019-12-10T00:00:00", 55)
    await backend.fluxes.create(newest)
    (result,) = await source_read_all(backend, filters)
    assert result.properties.median_flux == {"f151": 55}
    assert result.properties.flux_summaries["f151"].sample_count == 1
    assert result.properties.flux_summaries["f151"].latest_flux_mjy == 55
    assert result.properties.flux_summaries["f151"].all_time_median_mjy == 302.25
