"""Database initialization and catalog operations across storage backends."""

import asyncio
import math
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta, timezone
from threading import Event
from uuid import UUID, uuid4

import pandas as pd
import pytest
from astropy import units as u
from astropy.coordinates import SkyCoord
from psycopg import AsyncConnection, IntegrityError
from psycopg.conninfo import make_conninfo
from pydantic import ValidationError

from lightcurvedb.cli.setup import setup_database
from lightcurvedb.config import Settings, get_backend
from lightcurvedb.models import Cutout
from lightcurvedb.models.exceptions import CatalogConflict, CatalogNotFound
from lightcurvedb.models.mapcat import (
    AtomicMap,
    AtomicMapCoadd,
    CoaddMapToCoadd,
    DepthOneMap,
    PointingResidual,
    SkyCoverage,
    TimeDomainProcessing,
    TODDepthOne,
    TODToMap,
)
from lightcurvedb.models.pointing import (
    PointingModelStats,
    PolynomialCoefficients,
    PolynomialPointingModel,
)
from lightcurvedb.models.review import CandidateDecisionCommand
from lightcurvedb.models.source import Source, SourceProperties
from lightcurvedb.models.source_catalog import (
    AstroqueryService,
    EphemerisPoint,
    SolarSystemObject,
)
from lightcurvedb.storage.parquet import source as parquet_sources
from lightcurvedb.storage.parquet.maps import PandasMapStorage
from lightcurvedb.storage.parquet.source import PandasSourceStorage

catalog_backends = pytest.mark.parametrize(
    ("backend", "conflict"),
    [
        ("parquet", CatalogConflict),
        ("sqlite", sqlite3.IntegrityError),
        ("postgres", IntegrityError),
        ("timescale", IntegrityError),
    ],
    indirect=["backend"],
)


@pytest.fixture(autouse=True)
def setup_test_data():
    """Each example starts with an empty database."""


async def test_export_sqlite_catalog(backend, tmp_path):
    sources = backend.sources
    time = datetime(2025, 2, 1, 2, 3, 4, 567890, tzinfo=timezone(timedelta(hours=5)))
    target = Source(
        ra=359,
        dec=5,
        monitored=True,
        extra={"reference_name": "ACT"},
        properties={"median_flux": {"i1_90": 10}},
        first_seen=time,
        last_seen=time,
        status="novel",
        version=1,
        review_metadata={"notes": ["confirmed"]},
    )
    await sources.create(target)
    obj = await sources.create_sso(SolarSystemObject(name="Vesta", pointing=True))
    point = await sources.save_ephemeris(
        {"sso_id": obj.sso_id, "time": time, "ra_deg": 350, "dec_deg": -12}
    )
    service = await sources.create_service(
        AstroqueryService(name="VizieR export", config={"columns": ["RAJ2000"]})
    )

    path = tmp_path / "socat.sqlite"
    await sources.export_sqlite(path)

    with closing(sqlite3.connect(path)) as db:
        assert {
            name
            for (name,) in db.execute(
                "SELECT name FROM sqlite_schema WHERE type='table'"
            )
        } == {"sources", "solarsystem_objects", "moving_sources", "astroquery_services"}
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []

    settings = Settings(backend_type="sqlite", sqlite_path=path)
    async with get_backend(settings, initialize=False) as export:
        assert await export.sources.get(target.source_id) == target
        assert await export.sources.find_ssos(sso_id=obj.sso_id) == [obj]
        assert await export.sources.points(sso_id=obj.sso_id, start=time, end=time) == [
            point
        ]
        assert await export.sources.find_services(service_id=service.service_id) == [
            service
        ]


async def test_parquet_export_waits_for_sso_removal(tmp_path, monkeypatch):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    obj = await sources.create_sso(SolarSystemObject(name="Vesta"))
    await sources.save_ephemeris(
        {"sso_id": obj.sso_id, "time": datetime.now(UTC), "ra_deg": 350, "dec_deg": -12}
    )
    await sources.create(Source(source_id=obj.sso_id, ra=12, dec=9))

    ephemeris_deleted = asyncio.Event()
    finish_delete = asyncio.Event()
    read_frame = parquet_sources.read_frame

    async def pause_before_clearing_coordinates(path, **kwargs):
        if path == sources.path:
            ephemeris_deleted.set()
            await finish_delete.wait()
        return await read_frame(path, **kwargs)

    monkeypatch.setattr(
        parquet_sources, "read_frame", pause_before_clearing_coordinates
    )
    path = tmp_path / "socat.sqlite"
    reader = PandasSourceStorage(sources.path)
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(sources.delete_sso(obj.sso_id))
        await ephemeris_deleted.wait()
        exporting = tasks.create_task(reader.export_sqlite(path))
        try:
            done, _ = await asyncio.wait({exporting}, timeout=0.1)
            assert not done
        finally:
            finish_delete.set()

    settings = Settings(backend_type="sqlite", sqlite_path=path)
    async with get_backend(settings, initialize=False) as export:
        assert await export.sources.find_ssos(sso_id=obj.sso_id) == []
        assert await export.sources.points(sso_id=obj.sso_id) == []
        source = await export.sources.get(obj.sso_id)
        assert (source.ra, source.dec) == (None, None)


@pytest.mark.parametrize("interruption", ["cancel", "write_failure"])
async def test_parquet_export_recovers_interrupted_sso_removal(
    tmp_path, monkeypatch, interruption
):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    obj = await sources.create_sso(SolarSystemObject(name="Vesta"))
    await sources.save_ephemeris(
        {"sso_id": obj.sso_id, "time": datetime.now(UTC), "ra_deg": 350, "dec_deg": -12}
    )
    await sources.create(Source(source_id=obj.sso_id, ra=12, dec=9))

    with monkeypatch.context() as patch:
        if interruption == "cancel":
            ephemeris_deleted = asyncio.Event()
            read_frame = parquet_sources.read_frame

            async def pause_before_clearing_coordinates(path, **kwargs):
                if path == sources.path:
                    ephemeris_deleted.set()
                    await asyncio.Future()
                return await read_frame(path, **kwargs)

            patch.setattr(
                parquet_sources, "read_frame", pause_before_clearing_coordinates
            )
            async with asyncio.TaskGroup() as tasks:
                removing = tasks.create_task(sources.delete_sso(obj.sso_id))
                await ephemeris_deleted.wait()
                removing.cancel()
            assert removing.cancelled()
        else:
            to_parquet = pd.DataFrame.to_parquet

            def fail_during_ephemeris_write(frame, destination, **kwargs):
                if "ephem_id" in frame.columns:
                    destination.write(b"partial Parquet file")
                    raise OSError("ephemeris write failed")
                return to_parquet(frame, destination, **kwargs)

            patch.setattr(pd.DataFrame, "to_parquet", fail_during_ephemeris_write)
            with pytest.raises(OSError, match="ephemeris write failed"):
                await sources.delete_sso(obj.sso_id)

    assert await sources.find_ssos(sso_id=obj.sso_id) == []
    reader = PandasSourceStorage(sources.path)
    path = tmp_path / "socat.sqlite"
    with pytest.raises(CatalogConflict, match=str(obj.sso_id)):
        await reader.export_sqlite(path)
    assert not path.exists()

    await reader.delete_sso(obj.sso_id)
    with pytest.raises(CatalogNotFound, match=str(obj.sso_id)):
        await reader.delete_sso(obj.sso_id)
    await reader.delete_sso(obj.sso_id, missing_ok=True)
    await reader.export_sqlite(path)

    settings = Settings(backend_type="sqlite", sqlite_path=path)
    async with get_backend(settings, initialize=False) as export:
        assert await export.sources.find_ssos(sso_id=obj.sso_id) == []
        assert await export.sources.points(sso_id=obj.sso_id) == []
        source = await export.sources.get(obj.sso_id)
        assert (source.ra, source.dec) == (None, None)


async def test_parquet_export_reports_catalog_rewrite_during_read(
    tmp_path, monkeypatch
):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    open_parquet = parquet_sources.pq.ParquetFile

    def open_during_rewrite(path):
        path.write_bytes(b"")
        return open_parquet(path)

    monkeypatch.setattr(parquet_sources.pq, "ParquetFile", open_during_rewrite)
    with pytest.raises(CatalogConflict, match="changed during export"):
        await sources.export_sqlite(tmp_path / "socat.sqlite")


async def test_parquet_export_reads_committed_catalog_during_write(
    tmp_path, monkeypatch
):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    committed = Source(ra=12, dec=9)
    await sources.create(committed)

    loop = asyncio.get_running_loop()
    write_started = asyncio.Event()
    finish_write = Event()
    open_writer = parquet_sources.pq.ParquetWriter.__init__

    def pause_after_opening(writer, *args, **kwargs):
        open_writer(writer, *args, **kwargs)
        loop.call_soon_threadsafe(write_started.set)
        if not finish_write.wait(timeout=10):
            raise TimeoutError("Timed out waiting for the catalog export")

    monkeypatch.setattr(
        parquet_sources.pq.ParquetWriter, "__init__", pause_after_opening
    )
    path = tmp_path / "socat.sqlite"
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(sources.create(Source(ra=23, dec=13)))
        try:
            await asyncio.wait_for(write_started.wait(), timeout=5)
            await sources.export_sqlite(path)
        finally:
            finish_write.set()

    settings = Settings(backend_type="sqlite", sqlite_path=path)
    async with get_backend(settings, initialize=False) as export:
        assert await export.sources.get_all() == [committed]


async def test_parquet_source_uses_configured_file(tmp_path):
    path = tmp_path / "observing-targets.parquet"
    sources = PandasSourceStorage(path)
    await sources.setup()
    target = Source(ra=42, dec=-13, flux_mjy=12.5, monitored=True, pointing=False)
    await sources.create(target)
    reopened = PandasSourceStorage(path)
    assert await reopened.fixed_sources(source_id=target.source_id) == [target]
    frame = pd.read_parquet(path)
    assert frame.index.name == "source_id"
    row = frame.loc[str(target.source_id)]
    assert (row.flux_mjy, row.monitored, row.pointing) == (12.5, True, False)
    assert not (tmp_path / "sources.parquet").exists()


async def test_parquet_nullable_flux_and_metadata(tmp_path):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    measured = Source(ra=42, dec=-13, flux_mjy=float("nan"))
    missing = Source(ra=42, dec=-13)
    await sources.create_batch([measured, missing])
    assert math.isnan((await sources.get(measured.source_id)).flux_mjy)
    assert (await sources.get(missing.source_id)).flux_mjy is None

    invalid = measured.model_copy(
        update={"properties": SourceProperties(median_flux={"i1_90": float("nan")})}
    )
    with pytest.raises(ValueError):
        await sources.update(invalid)
    assert (await sources.get(measured.source_id)).properties is None

    path = tmp_path / "socat.sqlite"
    await sources.export_sqlite(path)
    settings = Settings(backend_type="sqlite", sqlite_path=path)
    async with get_backend(settings, initialize=False) as exported:
        assert math.isnan((await exported.sources.get(measured.source_id)).flux_mjy)
        assert (await exported.sources.get(missing.source_id)).flux_mjy is None


async def test_parquet_unclassified_cutouts_keep_their_source(tmp_path):
    now = datetime.now(UTC)
    catalog = Source(ra=1, dec=2)
    candidate = Source(
        ra=None,
        dec=None,
        first_seen=now,
        last_seen=now,
        status="unmatched",
        version=1,
    )
    settings = Settings(backend_type="parquet", parquet_base_path=tmp_path)
    async with settings.backend as backend:
        await backend.sources.create(catalog)
        await backend.sources.create(candidate)
        for source_id, code in [
            (catalog.source_id, 65536),
            (candidate.source_id, -65534),
        ]:
            cutout = Cutout(
                measurement_id=uuid4(),
                source_id=source_id,
                assignment=code,
                frequency=90,
                module="i1",
                time=now,
                data=[[1.0]],
                units="mJy",
            )
            await backend.cutouts.create(cutout)
            stored = pd.read_parquet(tmp_path / "cutouts" / f"{source_id}.parquet")
            assert stored.at[str(cutout.measurement_id), "assignment"] == code
            for unassigned in [False, True]:
                cutouts = await backend.cutouts.retrieve_cutouts_for_source(
                    source_id, unassigned=unassigned
                )
                assert cutouts == []

        with pytest.raises(CatalogConflict):
            await backend.sources.delete(catalog.source_id)
        await backend.unassigned_sources.delete(candidate.source_id)
        with pytest.raises(CatalogConflict):
            await backend.sources.delete(candidate.source_id)


async def test_delete_sso_clears_source_coordinates_and_preserves_review(backend):
    sources = backend.sources
    obj = await sources.create_sso(SolarSystemObject(name="Ceres"))
    now = datetime.now(UTC)
    candidate = Source(
        source_id=obj.sso_id,
        ra=34,
        dec=7,
        first_seen=now,
        last_seen=now,
        status="unmatched",
        version=1,
    )
    await backend.sources.create(candidate)
    await backend.unassigned_sources.decide(
        CandidateDecisionCommand(
            source_id=candidate.source_id,
            outcome="novel",
            novel_name="Reviewed target",
            expected_version=1,
            reviewer="test-reviewer",
        )
    )
    unrelated = Source(ra=12, dec=-6)
    await sources.create(unrelated)

    await sources.delete_sso(obj.sso_id)

    review = await backend.unassigned_sources.get(candidate.source_id)
    identity = await sources.get(candidate.source_id)
    assert review == identity
    assert review.status == "novel"
    assert (identity.ra, identity.dec) == (None, None)
    assert await sources.get(unrelated.source_id) == unrelated

    await sources.delete(unrelated.source_id)
    await sources.delete(candidate.source_id)


async def test_parquet_invalid_source_leaves_stored_targets_intact(tmp_path):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    original = Source(ra=1, dec=2)
    await sources.create(original)
    invalid = original.model_copy(update={"dec": 95})
    with pytest.raises(ValidationError):
        await sources.update(invalid)

    invalid.source_id = uuid4()
    with pytest.raises(ValidationError):
        await sources.create_batch([Source(ra=3, dec=4), invalid])
    assert await sources.get_all() == [original]


async def test_parquet_rejects_missing_catalog_fields(tmp_path):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    obj = SolarSystemObject(name="Ceres")
    service = AstroqueryService(name="VizieR", config={})
    with pytest.raises(ValidationError):
        await sources.create_sso(obj.model_copy(update={"name": None}))
    with pytest.raises(ValidationError):
        await sources.create_service(service.model_copy(update={"config": None}))
    assert await sources.find_ssos() == []
    assert await sources.find_services() == []


async def test_parquet_source_bounds_include_edges_and_wrap(tmp_path):
    sources = PandasSourceStorage(tmp_path / "sources.parquet")
    await sources.setup()
    west = Source(source_id=UUID(int=3), ra=-170, dec=-5)
    east = Source(source_id=UUID(int=2), ra=170, dec=5)
    center = Source(source_id=UUID(int=1), ra=0, dec=0)
    await sources.create_batch(
        [west, east, center, Source(ra=175, dec=6), Source(ra=None, dec=None)]
    )
    wrapped = await sources.get_in_bounds(170, -170, -5, 5)
    assert wrapped == [east, west]
    bounded = await sources.get_in_bounds(-170, 0, -5, 0)
    assert bounded == [center, west]


async def test_parquet_maps_use_configured_file(tmp_path):
    path = tmp_path / "observations" / "scans.parquet"
    maps = PandasMapStorage(path)
    await maps.setup()
    start = datetime(2025, 2, 1, tzinfo=UTC)
    scan = DepthOneMap(
        map_name="polar-scan",
        tube_slot="i1",
        frequency="f090",
        ctime=start,
        start_time=start,
        stop_time=start,
    )
    await maps.create(scan)
    tile = SkyCoverage(map_id=scan.map_id, x=35, y=17)
    await maps.create(tile)
    reopened = PandasMapStorage(path)
    assert await reopened.maps_by_coverage(SkyCoord(359, 87, unit="deg").icrs) == [scan]
    assert path.is_file()
    assert not path.with_name("depth_one_maps.parquet").exists()
    tiles = pd.read_parquet(path.with_name("depth_one_sky_coverage.parquet"))
    assert tiles.to_dict("records") == [tile.model_dump(mode="json")]


async def test_parquet_rejects_invalid_processing_target_before_write(tmp_path):
    maps = PandasMapStorage(tmp_path / "maps.parquet")
    await maps.setup()
    status = TimeDomainProcessing(map_id=uuid4(), processing_status="pending")
    status.map_id = None
    with pytest.raises(ValidationError):
        await maps.create(status)
    assert await maps.find(TimeDomainProcessing) == []


@pytest.mark.parametrize("name", ["tod_depth_one.parquet", "TOD_DEPTH_ONE.parquet"])
def test_parquet_map_file_cannot_replace_a_related_table(tmp_path, name):
    with pytest.raises(ValueError, match="another catalog table"):
        PandasMapStorage(tmp_path / name)
    assert not any(tmp_path.iterdir())


@pytest.mark.parametrize("entry", ["lightcurvedb", "socat", "mapcat"])
@pytest.mark.parametrize("engine", ["sqlite", "parquet"])
async def test_setup_database_creates_observation_and_catalog_storage(
    tmp_path, monkeypatch, engine, entry
):
    database = tmp_path / "catalog.sqlite"
    monkeypatch.setenv("LIGHTCURVEDB_BACKEND_TYPE", engine)
    monkeypatch.setenv("LIGHTCURVEDB_SQLITE_PATH", str(database))
    monkeypatch.setenv("LIGHTCURVEDB_PARQUET_BASE_PATH", str(tmp_path))
    if entry == "socat":
        from socat.client.db import Client

        Client().storage.close()
    elif entry == "mapcat":
        from lightcurvedb.toolkit.maps.settings import Settings

        Settings().client.close()
    else:
        await setup_database()

    if engine == "sqlite":
        with closing(sqlite3.connect(database)) as db:
            tables = {
                name
                for (name,) in db.execute(
                    "SELECT name FROM sqlite_schema WHERE type='table'"
                )
            }
        assert "flux_measurements" in tables
    else:
        tables = {path.stem for path in tmp_path.glob("*.parquet")}
        assert (tmp_path / "fluxes").is_dir()
    assert {"sources", "moving_sources", "depth_one_maps"} <= tables


@pytest.mark.parametrize("engine", ["postgres", "timescale"])
async def test_concurrent_setup_on_empty_schema(engine, request):
    database = request.getfixturevalue(f"{engine}_database")
    settings = Settings(
        backend_type=engine,
        postgres_host=database.get_container_host_ip(),
        postgres_port=database.get_exposed_port(5432),
        postgres_db="test_lightcurvedb",
    )
    async with await AsyncConnection.connect(settings.database_url) as conn:
        await conn.execute("CREATE SCHEMA concurrent_setup")
    url = make_conninfo(
        settings.database_url, options="-csearch_path=concurrent_setup,public"
    )
    await asyncio.gather(*(setup_database(settings, conninfo=url) for _ in range(4)))
    async with await AsyncConnection.connect(url) as conn:
        tables = await conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'concurrent_setup'"
        )
        assert {"flux_measurements", "sources", "moving_sources", "depth_one_maps"} <= {
            name for (name,) in await tables.fetchall()
        }


@catalog_backends
async def test_catalog_observation_and_ephemeris(backend, conflict):
    observed = datetime.fromisoformat("2025-06-15T23:12:34.456789-04:00")
    observation = DepthOneMap(
        map_name="ceres-scan",
        tube_slot="i1",
        frequency="f090",
        ctime=observed,
        start_time=observed,
        stop_time=observed + timedelta(minutes=5),
        notes={"quality": {"flags": ["clear"], "usable": True}},
    )
    maps = backend.maps
    await maps.create(observation)
    tile = SkyCoverage(map_id=observation.map_id, x=4, y=2)
    await maps.create(tile)
    assert await maps.get(DepthOneMap, map_id=tile.map_id) == observation
    assert await maps.find(SkyCoverage, map_id=tile.map_id) == [tile]

    coefficient = PolynomialCoefficients(
        coeffs={"x^0y^0": 0.25}, labels={"x": "ra", "y": "dec"}, poly_order=0
    )
    await maps.create(
        PointingResidual(
            map_id=observation.map_id,
            residual_model=PolynomialPointingModel(
                poly_order=0,
                ra_model_coefficients=coefficient,
                dec_model_coefficients=coefficient,
            ),
            residual_stats=PointingModelStats(mean_ra_offset=15 * u.arcmin),
        ),
    )
    (fit,) = await maps.find(PointingResidual, map_id=observation.map_id)
    corrected = fit.residual_model.predict(SkyCoord(5 * u.deg, 1 * u.deg))
    assert (corrected.ra.deg, corrected.dec.deg) == pytest.approx((4.75, 0.75))
    assert fit.residual_stats.mean_ra_offset.to_value(u.arcmin) == pytest.approx(15)

    sources = backend.sources
    ceres = SolarSystemObject(name="Ceres", mpc_id=1)
    await sources.create_sso(ceres)
    with pytest.raises(conflict):
        await sources.create_sso(ceres)
    position = EphemerisPoint(
        sso_id=ceres.sso_id, time=observed, ra_deg=42.0, dec_deg=-13.0, flux_mjy=0.0
    )
    stored = await sources.save_ephemeris(position.model_dump())
    assert stored.ephem_id == position.ephem_id
    assert await sources.points(
        sso_id=ceres.sso_id, start=observed.astimezone(UTC), end=observed
    ) == [stored]

    await maps.delete(DepthOneMap, map_id=tile.map_id)
    assert await maps.find(SkyCoverage, map_id=tile.map_id) == []
    await sources.delete_sso(ceres.sso_id)
    assert await sources.points(sso_id=ceres.sso_id) == []


async def test_map_json_metadata_round_trip(backend):
    observed = datetime.fromisoformat("2025-06-15T23:12:34.456789-04:00")
    scan_id = uuid4()
    record = DepthOneMap(
        map_name="metadata-scan",
        tube_slot="i1",
        frequency="f090",
        ctime=observed,
        start_time=observed,
        stop_time=observed,
        notes={"samples": [float("nan"), observed, scan_id]},
    )
    expected = record.model_copy(
        update={"notes": {"samples": [None, observed.isoformat(), str(scan_id)]}}
    )
    maps = backend.maps
    assert await maps.create(record) == expected
    assert await maps.find(DepthOneMap, notes=record.notes) == [expected]

    record.notes = {"quality": {"bounds": [float("-inf"), 1.5, float("inf")]}}
    expected.notes = {"quality": {"bounds": [None, 1.5, None]}}
    assert await maps.update(record) == expected
    assert await maps.get(DepthOneMap, map_id=record.map_id) == expected
    await maps.delete(DepthOneMap, map_id=record.map_id)


async def test_map_time_range_and_intervals(backend):
    maps = backend.maps
    assert await maps.map_time_range() is None
    start = datetime.fromisoformat("2025-02-01T20:00:00-04:00")
    hour = timedelta(hours=1)
    records = [
        DepthOneMap(
            map_name=name,
            frequency=band,
            tube_slot=tube,
            start_time=start + offset * hour,
            stop_time=start + (offset + 1) * hour,
            ctime=start + offset * hour,
        )
        for name, band, tube, offset in (
            ("late", "f150", "i3", 2),
            ("other-tube", "f150", "i6", 1),
            ("early", "f090", "i1", 0),
            ("other-band", "f220", "i1", 1),
            ("at-bound", "f090", "i1", 3),
        )
    ]
    for record in records:
        await maps.create(record)
    assert await maps.map_time_range() == (start, start + 4 * hour)
    intervals = await maps.map_intervals(
        frequencies=["f090", "f150"],
        tube_slots=["i1", "i3"],
        start=start.astimezone(UTC),
        end=start + 3 * hour,
    )
    assert [(i.map_id, i.frequency, i.start_time, i.stop_time) for i in intervals] == [
        (r.map_id, r.frequency, r.start_time, r.stop_time)
        for r in (records[2], records[0])
    ]
    for record in records:
        await maps.delete(DepthOneMap, map_id=record.map_id)


@catalog_backends
async def test_map_discovery_and_input_observations(backend, conflict):
    catalog = backend.maps
    start = datetime(2025, 2, 1, tzinfo=UTC)
    record = DepthOneMap(
        map_name="polar-scan",
        tube_slot="i1",
        frequency="f090",
        start_time=start,
        stop_time=start,
        ctime=start,
    )
    await catalog.create(record)
    assert await catalog.observations_for_map(record.map_id) == []
    unlinked, first, second = [
        await catalog.create(
            TODDepthOne(
                obs_id=name,
                telescope="lat",
                tube_slot="i1",
                frequency="f090",
                ctime=start,
            ),
        )
        for name in ("no-pixels", "polar-a", "polar-b")
    ]
    for tod in (second, first):
        await catalog.create(
            TODToMap(tod_id=tod.tod_id, map_id=record.map_id),
        )
    assert await catalog.observations_for_map(record.map_id) == [first, second]
    observations, missing = await catalog.maps_by_observations(
        [unlinked.obs_id, first.obs_id, second.obs_id]
    )
    assert observations == {first.obs_id: [record], second.obs_id: [record]}
    assert missing == [unlinked.obs_id]
    with pytest.raises(CatalogNotFound):
        await catalog.maps_by_observations(["unknown-observation"])
    with pytest.raises(CatalogNotFound):
        await catalog.observations_for_map(uuid4())

    tile = SkyCoverage(map_id=record.map_id, x=35, y=17)
    await catalog.create(tile)
    with pytest.raises(conflict):
        await catalog.create(tile)
    with pytest.raises(conflict):
        await catalog.create(tile.model_copy(update={"map_id": uuid4()}))
    hit, miss = SkyCoord([359, 1], [87, 0], unit="deg").icrs
    assert await catalog.maps_by_coverage(hit) == [record]
    assert await catalog.maps_by_coverage([miss, hit, hit]) == [[], [record], [record]]
    await catalog.delete(DepthOneMap, map_id=record.map_id)
    for tod in (unlinked, first, second):
        await catalog.delete(TODDepthOne, tod_id=tod.tod_id)


@pytest.mark.parametrize("x,y", [(-1, 0), (36, 0), (0, -1), (0, 18)])
def test_sky_coverage_indices(x, y):
    with pytest.raises(ValidationError):
        SkyCoverage(map_id=uuid4(), x=x, y=y)


async def test_map_selection_by_tile_and_time_window(backend):
    start = datetime(2025, 4, 2, tzinfo=UTC)
    record = DepthOneMap(
        map_name="nightly-scan",
        tube_slot="i1",
        frequency="f090",
        ctime=start,
        start_time=start,
        stop_time=start + timedelta(minutes=1),
    )
    tile = SkyCoverage(map_id=record.map_id, x=0, y=0)

    maps = backend.maps
    await maps.create(record)
    await maps.create(tile)
    selection = dict(
        ids=[record.map_id], tiles=[(0, 0)], start=start, end=record.stop_time
    )
    assert await maps.select_maps(DepthOneMap, **selection) == [record]
    assert not await maps.select_maps(
        DepthOneMap, time_binning="restrictive", **selection
    )
    await maps.delete(DepthOneMap, map_id=record.map_id)


@catalog_backends
async def test_generated_map_identifier_after_explicit_import(backend, conflict):
    catalog = backend.maps
    observation = AtomicMap(
        obs_id="split-observation",
        telescope="lat",
        freq_channel="f090",
        wafer="ws0",
        ctime=datetime(2025, 2, 1, tzinfo=UTC),
        split_label="full",
    )
    for identifier in (1, 10, 3):
        record = observation.model_copy(update={"atomic_map_id": identifier})
        imported = await catalog.create(record)
        assert imported.atomic_map_id == identifier
    with pytest.raises(conflict):
        await catalog.create(imported)
    generated = await catalog.create(observation)
    assert generated.atomic_map_id > 10
    assert (
        await catalog.get(AtomicMap, atomic_map_id=generated.atomic_map_id) == generated
    )


async def test_parquet_coadd_links_in_both_directions(tmp_path):
    maps = PandasMapStorage(tmp_path / "scans.parquet")
    await maps.setup()

    start = datetime(2025, 2, 1, tzinfo=UTC)
    coadd = AtomicMapCoadd(
        coadd_name="nightly",
        prefix_path="night",
        platform="lat",
        interval="night",
        start_time=start,
        stop_time=start + timedelta(hours=1),
        freq_channel="f090",
        geom_file_path="night/geometry.fits",
        split_label="full",
    )
    first = 2**53 + 1
    middle, last = first + 1, first + 2
    for coadd_id in (first, middle, last):
        await maps.create(coadd.model_copy(update={"coadd_id": coadd_id}))

    await maps.create(CoaddMapToCoadd(parent_coadd_id=first, child_coadd_id=middle))
    await maps.create(CoaddMapToCoadd(parent_coadd_id=middle, child_coadd_id=last))
    direct = CoaddMapToCoadd(parent_coadd_id=first, child_coadd_id=last)
    await maps.create(direct)

    await maps.delete(AtomicMapCoadd, coadd_id=middle)
    assert await maps.find(CoaddMapToCoadd) == [direct]
