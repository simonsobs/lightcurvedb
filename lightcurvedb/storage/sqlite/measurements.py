"""SQLite storage for flux observations and cutouts."""

import json
from io import BytesIO
from uuid import UUID

import pyarrow.parquet as pq
from pydantic import TypeAdapter
from uuid_extensions import uuid7

from lightcurvedb.models import Cutout, FluxMeasurement, UnassignedFluxMeasurement
from lightcurvedb.models.exceptions import (
    CutoutNotFoundException,
    FluxMeasurementNotFoundException,
    UnassignedFluxMeasurementNotFoundException,
)
from lightcurvedb.storage.sqlite.table import SQLiteTable

FLUX_SCHEMA = """
    CREATE TABLE IF NOT EXISTS {table} (
        measurement_id TEXT PRIMARY KEY NOT NULL,
        frequency INTEGER NOT NULL, module TEXT NOT NULL,
        source_id TEXT NOT NULL REFERENCES {sources}(source_id),
        time TEXT NOT NULL,
        ra REAL NOT NULL CHECK (ra BETWEEN -180 AND 180),
        dec REAL NOT NULL CHECK (dec BETWEEN -90 AND 90),
        ra_uncertainty REAL, dec_uncertainty REAL,
        flux REAL NOT NULL, flux_err REAL NOT NULL, extra TEXT,
        flags INTEGER NOT NULL DEFAULT 0,
        flag_overrides INTEGER NOT NULL DEFAULT 0,
        FOREIGN KEY (frequency, module) REFERENCES instruments(frequency, module)
    );
    CREATE INDEX IF NOT EXISTS idx_{table}_source_time ON {table}(source_id, time);
"""


class SQLiteFluxStorage(SQLiteTable):
    table = "flux_measurements"
    model = FluxMeasurement
    not_found = FluxMeasurementNotFoundException
    json_columns = ("extra",)
    schema = FLUX_SCHEMA.format(table=table, sources="sources")

    async def create(self, measurement: FluxMeasurement) -> UUID:
        async with self.connection.transaction():
            self.insert([measurement])
        return measurement.measurement_id

    async def create_batch(
        self, measurements: list[FluxMeasurement], bulk_insert_mode=None
    ) -> None:
        async with self.connection.transaction():
            self.insert(measurements)

    async def ingest_dataframe(self, parquet_bytes: BytesIO, parquet_ingest_mode=None):
        table = pq.read_table(parquet_bytes)
        unknown = set(table.column_names).difference(FluxMeasurement.model_fields)
        if unknown:
            raise ValueError(f"Unknown flux columns: {', '.join(sorted(unknown))}")
        measurements = []
        for row in table.to_pylist():
            if row.get("measurement_id") is None:
                row["measurement_id"] = uuid7()
            if isinstance(row.get("extra"), str):
                row["extra"] = json.loads(row["extra"])
            measurements.append(FluxMeasurement.model_validate(row))
        await self.create_batch(measurements)

    async def get(self, measurement_id: UUID) -> FluxMeasurement:
        return await self.one(measurement_id=measurement_id)

    async def get_all_for_source(self, source_id: UUID) -> list[FluxMeasurement]:
        return await self.select("WHERE source_id = ? ORDER BY time", (str(source_id),))

    async def observed_source_ids(self) -> list[UUID]:
        async with self.connection.transaction(write=False) as db:
            rows = db.execute("SELECT DISTINCT source_id FROM flux_measurements")
            return TypeAdapter(list[UUID]).validate_python(row[0] for row in rows)

    async def delete(self, measurement_id: UUID) -> None:
        await self.remove(measurement_id=measurement_id)


class SQLiteUnassignedFluxStorage(SQLiteFluxStorage):
    table = "unassigned_flux_measurements"
    model = UnassignedFluxMeasurement
    not_found = UnassignedFluxMeasurementNotFoundException
    schema = FLUX_SCHEMA.format(table=table, sources="unassigned_sources")

    async def get_for_source(self, source_id: UUID) -> list[UnassignedFluxMeasurement]:
        return await self.get_all_for_source(source_id)

    async def move_to_source(self, *, source_id: UUID, target_source_id: UUID) -> None:
        async with self.connection.transaction():
            self.connection.execute(
                "UPDATE unassigned_flux_measurements SET source_id = ? WHERE source_id = ?",
                (str(target_source_id), str(source_id)),
            )


class SQLiteCutoutStorage(SQLiteTable):
    table = "cutouts"
    model = Cutout
    not_found = CutoutNotFoundException
    json_columns = ("data",)
    schema = """
        CREATE TABLE IF NOT EXISTS cutouts (
            measurement_id TEXT PRIMARY KEY NOT NULL REFERENCES flux_measurements(measurement_id),
            source_id TEXT NOT NULL REFERENCES sources(source_id),
            frequency INTEGER NOT NULL, module TEXT NOT NULL,
            data TEXT NOT NULL, time TEXT NOT NULL, units TEXT NOT NULL,
            flags INTEGER NOT NULL DEFAULT 0,
            flag_overrides INTEGER NOT NULL DEFAULT 0,
            FOREIGN KEY (frequency, module) REFERENCES instruments(frequency, module)
        );
        CREATE INDEX IF NOT EXISTS idx_cutouts_source ON cutouts(source_id);
    """

    async def create(self, cutout: Cutout) -> UUID:
        async with self.connection.transaction():
            self.insert([cutout])
        return cutout.measurement_id

    async def create_batch(self, cutouts: list[Cutout], bulk_insert_mode=None) -> None:
        async with self.connection.transaction():
            self.insert(cutouts)

    async def retrieve_cutouts_for_source(self, source_id: UUID) -> list[Cutout]:
        return await self.select("WHERE source_id = ? ORDER BY time", (str(source_id),))

    async def retrieve_cutout(self, source_id: UUID, measurement_id: UUID) -> Cutout:
        return await self.one(source_id=source_id, measurement_id=measurement_id)

    async def delete(self, measurement_id: UUID) -> None:
        await self.remove(measurement_id=measurement_id)
