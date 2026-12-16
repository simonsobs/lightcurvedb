import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from lightcurvedb.client.source import source_read_all
from lightcurvedb.config import Settings
from lightcurvedb.models.flags import PhotometryAssignment
from lightcurvedb.models.flux import FluxMeasurement
from lightcurvedb.models.flux_filter import FluxFilter
from lightcurvedb.models.instrument import Instrument
from lightcurvedb.models.source import Source


@pytest.mark.parametrize("engine", ["sqlite", "parquet"])
def test_archival_flux_windows_and_backfill(tmp_path, engine):
    async def check():
        settings = Settings(
            backend_type=engine,
            sqlite_path=tmp_path / "lightcurvedb.sqlite",
            parquet_base_path=tmp_path / "parquet",
        )
        async with settings.backend as backend:
            source = Source(name="Archival source", ra=0, dec=0, flux_mjy=600)
            missing = Source(name="No observations", ra=0, dec=0)
            await backend.sources.create_batch([source, missing])
            await backend.instruments.create(
                Instrument(
                    frequency=150,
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
                    frequency=150,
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
            filters = FluxFilter(flux_frequency=150, min_flux_mjy=0, max_flux_mjy=100)

            (result,) = await source_read_all(backend, filters)
            assert result.source_id == source.source_id
            assert result.flux_mjy == 600
            assert result.properties.median_flux == {"f150": 0}
            summary = result.properties.flux_summaries["f150"]
            assert summary.window_end.isoformat() == "2019-11-08T12:00:00+00:00"
            assert summary.sample_count == 3
            assert len(await source_read_all(backend)) == 2
            (observed,) = await source_read_all(
                backend, FluxFilter(), observed_only=True
            )
            assert observed.source_id == source.source_id
            assert observed.properties.median_flux == {"f150": 0}
            assert not await source_read_all(backend, FluxFilter(flux_frequency=90))

            custom = FluxFilter(
                flux_frequency=150,
                flux_start="2019-11-08T00:00:00Z",
                flux_end="2019-11-08T12:00:00Z",
            )
            (result,) = await source_read_all(backend, custom)
            assert result.properties.median_flux == {"f150": 0}
            assert result.properties.flux_summaries["f150"].sample_count == 1

            backfill = measurement(
                "2019-11-07T00:00:00", 100, flags=1, flag_overrides=1
            )
            await backend.fluxes.create(backfill)
            (result,) = await source_read_all(backend, filters)
            assert result.properties.median_flux == {"f150": 40}

            await backend.fluxes.delete(backfill.measurement_id)
            (result,) = await source_read_all(backend, filters)
            assert result.properties.median_flux == {"f150": 0}

            await backend.instruments.create(
                Instrument(
                    frequency=150,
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
            assert result.properties.median_flux == {"f150": 50}
            assert result.properties.flux_summaries["f150"].sample_count == 4

            (result,) = await source_read_all(backend, custom)
            assert result.properties.median_flux == {"f150": 50}
            assert result.properties.flux_summaries["f150"].sample_count == 2

    asyncio.run(check())
