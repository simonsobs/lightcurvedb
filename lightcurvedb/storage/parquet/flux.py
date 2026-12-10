from __future__ import annotations

from datetime import UTC
from io import BytesIO
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
from uuid import UUID

import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq
from asyncer import asyncify
from typing_extensions import Literal
from uuid_extensions import uuid7

from lightcurvedb.models.exceptions import (
    CatalogConflict,
    FluxMeasurementNotFoundException,
)
from lightcurvedb.models.flags import CATALOG_ASSIGNMENTS, PhotometryAssignment
from lightcurvedb.models.flux import FluxMeasurement
from lightcurvedb.storage.parquet.observations import (
    append_observations,
    measurement_files,
    select_observations,
    write_observations,
)
from lightcurvedb.storage.parquet.table import read_frame, save_rows
from lightcurvedb.storage.prototype.flux import ProvidesFluxMeasurementStorage


def measurements_frame(measurements: list[FluxMeasurement]) -> pd.DataFrame:
    """Index observations by ID and normalize their times for pandas calculations."""
    rows = []
    for measurement in measurements:
        row = measurement.model_dump(exclude={"extra"})
        row["extra"] = (
            measurement.extra.model_dump(exclude_unset=True)
            if measurement.extra is not None
            else None
        )
        rows.append(row)
    frame = pd.DataFrame.from_records(
        rows, columns=list(FluxMeasurement.model_fields)
    ).set_index("measurement_id")
    frame["time"] = pd.to_datetime(frame["time"], utc=True)
    return frame


class PandasFluxMeasurementStorage(ProvidesFluxMeasurementStorage):
    def __init__(self, path: Path):
        self.base_path = path.with_suffix("") if path.suffix == ".parquet" else path

    async def setup(self) -> None:
        self.base_path.mkdir(parents=True, exist_ok=True)

    @asyncify
    def observed_source_ids(self) -> list[UUID]:
        """Return the distinct catalog source IDs with assigned flux measurements."""
        source_ids = []
        for path in self.base_path.glob("*.parquet"):
            table = pq.read_table(
                path,
                columns=["source_id"],
                filters=pc.field("assignment").isin(CATALOG_ASSIGNMENTS),
                partitioning=None,
            )
            if table.num_rows:
                source_ids.append(UUID(path.stem))
        return sorted(source_ids)

    async def create(self, measurement: FluxMeasurement) -> UUID:
        """Insert a single measurement."""
        await self.create_batch([measurement])
        return measurement.measurement_id

    @asyncify
    def get(self, measurement_id: UUID) -> FluxMeasurement:
        """Retrieve one assigned measurement by ID."""
        rows = select_observations(self.base_path, measurement_id=measurement_id)
        if not rows:
            raise FluxMeasurementNotFoundException(
                f"FluxMeasurement {measurement_id} not found"
            )
        return FluxMeasurement.model_validate(rows[0])

    @asyncify
    def get_all_for_source(self, source_id: UUID) -> list[FluxMeasurement]:
        """Retrieve all assigned flux measurements for a catalog source."""
        rows = select_observations(self.base_path, source_id=source_id)
        return [FluxMeasurement.model_validate(row) for row in rows]

    async def create_batch(
        self,
        measurements: list[FluxMeasurement],
        bulk_insert_mode: Literal["unnest", "json", "csv"] | None = None,
        *,
        resume: bool = False,
    ) -> None:
        """Bulk insert assigned and candidate measurements."""
        if resume:
            raise ValueError("Resumable observations require a SQL backend")

        source_path = self.base_path.with_name("sources.parquet")
        detections = [
            row
            for row in measurements
            if row.assignment
            in (PhotometryAssignment.UNASSIGNED, PhotometryAssignment.NOISE)
        ]
        sources = {}
        if detections and source_path.exists():
            ids = {str(row.source_id) for row in detections}
            frame = await read_frame(
                source_path, filters=pc.field("source_id").isin(list(ids))
            )
            sources = frame.to_dict("index")

        changed = set()
        for measurement in detections:
            key = str(measurement.source_id)
            row = sources.get(key)
            if (
                row is None
                or row["status"] not in (None, "unmatched", "noise")
                or row["reviewed_by"] is not None
                or row["reviewed_at"] is not None
            ):
                continue
            time = measurement.time
            if time.tzinfo is None:
                time = time.replace(tzinfo=UTC)
            if row["first_seen"] is None or time < row["first_seen"]:
                row["first_seen"] = time
            if row["last_seen"] is None or time > row["last_seen"]:
                row["last_seen"] = time
            if measurement.assignment == PhotometryAssignment.UNASSIGNED:
                row["status"] = "unmatched"
            row["status"] = row["status"] or "noise"
            row["version"] = row["version"] or 1
            changed.add(key)

        if not changed:
            await append_observations(self.base_path, measurements)
            return

        # Stage the review and flux files together so a failed write cannot
        # leave a review for a detection that was never stored.
        with TemporaryDirectory(dir=self.base_path) as temporary:
            stage = Path(temporary)
            fluxes = stage / "fluxes"
            fluxes.mkdir()
            names = {f"{row.source_id}.parquet" for row in measurements}
            files = {self.base_path / name: fluxes / name for name in names}
            files[source_path] = stage / source_path.name
            for path, staged in files.items():
                if path.exists():
                    copyfile(path, staged)
                    staged.with_suffix(".original").hardlink_to(path)
            await append_observations(fluxes, measurements)
            await save_rows(
                files[source_path],
                [sources[key] | {"source_id": key} for key in changed],
                replace=True,
            )

            committed = []
            try:
                for path, staged in files.items():
                    staged.replace(path)
                    committed.append(path)
            except OSError:
                for path in committed:
                    original = files[path].with_suffix(".original")
                    if original.exists():
                        original.replace(path)
                    else:
                        path.unlink()
                raise

    async def ingest_dataframe(
        self,
        parquet_bytes: BytesIO,
        parquet_ingest_mode: Literal["csv", "duckdb"] | None = None,
    ) -> None:
        """Ingest a transferred Parquet file using the ordinary measurement writer."""
        measurements = []
        for row in pq.read_table(parquet_bytes).to_pylist():
            if row.get("measurement_id") is None:
                row["measurement_id"] = uuid7()
            measurements.append(FluxMeasurement.model_validate(row))
        await self.create_batch(measurements)

    @asyncify
    def delete(self, measurement_id: UUID) -> None:
        """Remove catalog photometry, retaining the original candidate detection."""
        key = str(measurement_id)
        for path, rows, matches in measurement_files(self.base_path, key):
            promoted = [
                row
                for row in matches
                if row["assignment"] == PhotometryAssignment.ASSIGNED
            ]
            if promoted and select_observations(
                self.base_path.with_name("cutouts"), measurement_id=measurement_id
            ):
                raise CatalogConflict(
                    f"Cutout still references measurement {measurement_id}"
                )
            for row in promoted:
                row["assignment"] = PhotometryAssignment.UNASSIGNED
            kept = [
                row
                for row in rows
                if row["measurement_id"] != key
                or row["assignment"] not in CATALOG_ASSIGNMENTS
            ]
            write_observations(path, kept)
