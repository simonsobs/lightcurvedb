"""Read and rewrite the flux or cutout file for a source."""

from collections import defaultdict
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from math import fsum, isfinite
from pathlib import Path
from statistics import mean, median
from tempfile import TemporaryDirectory
from uuid import UUID

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from asyncer import asyncify
from pydantic import TypeAdapter, ValidationError

from lightcurvedb.models import Cutout, FluxMeasurement
from lightcurvedb.models.flags import (
    CATALOG_ASSIGNMENTS,
    REVIEW_ASSIGNMENTS,
    PhotometryAssignment,
)
from lightcurvedb.models.flux_filter import FluxSummary

FLUX_SUMMARIES = b"lightcurvedb.flux_summaries"
flux_summary_adapter = TypeAdapter(dict[int, FluxSummary])


def with_flux_summaries(table: pa.Table, rows: list[dict]) -> pa.Table:
    """Store the recent band summaries in the same file as the observations."""
    bands = defaultdict(list)
    for row in rows:
        if (
            row["assignment"] in CATALOG_ASSIGNMENTS
            and not row["flags"] & ~row["flag_overrides"]
            and isfinite(row["flux"])
        ):
            time = row["time"]
            time = (
                time.replace(tzinfo=UTC)
                if time.tzinfo is None
                else time.astimezone(UTC)
            )
            bands[row["frequency"]].append(
                (
                    time,
                    row["measurement_id"],
                    row["module"],
                    row["flux"],
                    row["flux_err"],
                )
            )

    summaries = {}
    origin = datetime(2000, 1, 3, tzinfo=UTC)
    for frequency, observations in bands.items():
        latest, _, _, latest_flux, _ = max(observations)
        start = origin + timedelta(days=30 * ((latest - origin).days // 30))
        recent = defaultdict(list)
        weighted = []
        for time, _, module, flux, error in observations:
            if time >= start:
                recent[module].append(flux)
            if error is not None and isfinite(error) and error > 0:
                variance = error * error
                weight = 1 / variance if variance else 0
                if 1e-300 <= weight <= 1e300:
                    weighted.append((flux * weight, weight))
        summaries[frequency] = FluxSummary(
            median_mjy=mean(median(values) for values in recent.values()),
            weighted_mean_mjy=(
                fsum(product for product, _ in weighted)
                / fsum(weight for _, weight in weighted)
                if weighted
                else None
            ),
            latest_flux_mjy=latest_flux,
            window_end=latest,
            sample_count=sum(map(len, recent.values())),
            weighted_sample_count=len(weighted),
        )
    metadata = dict(table.schema.metadata or {})
    metadata[FLUX_SUMMARIES] = flux_summary_adapter.dump_json(summaries)
    return table.replace_schema_metadata(metadata)


def replace_observation_file(path: Path, table: pa.Table) -> None:
    """Publish observations and their summary footer together."""
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary = Path(directory) / path.name
        pq.write_table(table, temporary)
        if path.exists():
            temporary.chmod(path.stat().st_mode & 0o777)
        temporary.replace(path)


def read_flux_summaries(path: Path) -> dict[int, FluxSummary] | None:
    payload = (pq.read_metadata(path).metadata or {}).get(FLUX_SUMMARIES)
    try:
        return (
            flux_summary_adapter.validate_json(payload) if payload is not None else None
        )
    except ValidationError:
        # Older footers used the all-time median. Setup rebuilds them from the file.
        return None


@asyncify
def initialize_flux_summaries(directory: Path) -> None:
    """Backfill legacy Parquet footers when the backend opens."""
    for path in directory.glob("*.parquet"):
        if read_flux_summaries(path) is None:
            table = pq.read_table(path, partitioning=None)
            replace_observation_file(
                path, with_flux_summaries(table, table.to_pylist())
            )


def read_observations(path: Path, filters: pc.Expression | None = None) -> list[dict]:
    """Read observation records, including nested metadata and cutout pixels."""
    if not path.exists():
        return []
    return pq.read_table(path, filters=filters, partitioning=None).to_pylist()


def write_observations(path: Path, rows: list[dict]) -> None:
    """Rewrite a source file, preserving the measurement index and storage types."""
    if not rows:
        path.unlink(missing_ok=True)
        return

    frame = pd.DataFrame(rows).set_index("measurement_id")
    frame = frame.astype(
        {
            "source_id": "string",
            "assignment": "int64",
            "flags": "uint32",
            "flag_overrides": "uint32",
        }
    )
    # Use the original values so a measured NaN stays distinct from a null.
    table = pa.Table.from_pylist(rows, schema=pa.Schema.from_pandas(frame))
    if "flux" in table.column_names:
        replace_observation_file(path, with_flux_summaries(table, rows))
    else:
        pq.write_table(table, path)


@asyncify
def append_observations(
    directory: Path, observations: Sequence[FluxMeasurement | Cutout]
) -> None:
    """Append measurements or cutouts to their current source files."""
    by_source = {}
    for observation in observations:
        row = observation.model_dump()
        row["measurement_id"] = str(observation.measurement_id)
        if observation.source_id is not None:
            row["source_id"] = str(observation.source_id)
        by_source.setdefault(row["source_id"], []).append(row)

    for source_id, rows in by_source.items():
        path = directory / f"{source_id}.parquet"
        write_observations(path, read_observations(path) + rows)


def select_observations(
    directory: Path,
    *,
    source_id: UUID | None = None,
    measurement_id: UUID | None = None,
    unassigned: bool = False,
) -> list[dict]:
    """Read a source file directly or look up a measurement across files by ID."""
    states = REVIEW_ASSIGNMENTS if unassigned else CATALOG_ASSIGNMENTS
    selection = pc.field("assignment").isin(states)
    if measurement_id is not None:
        selection &= pc.field("measurement_id") == str(measurement_id)
    if source_id is not None:
        return read_observations(directory / f"{source_id}.parquet", selection)
    rows = []
    for path in directory.glob("*.parquet"):
        rows.extend(read_observations(path, selection))
    return rows


def measurement_files(
    directory: Path, key: str
) -> Iterator[tuple[Path, list[dict], list[dict]]]:
    """Yield the source file, its rows and the records with the requested ID."""
    for path in directory.glob("*.parquet"):
        rows = read_observations(path)
        matches = [row for row in rows if row["measurement_id"] == key]
        if matches:
            yield path, rows, matches


@asyncify
def has_observations(path: Path) -> bool:
    """Check for any observations before deleting their source."""
    return path.exists() and pq.read_metadata(path).num_rows > 0


@asyncify
def move_pending(directory: Path, source_id: UUID, target_source_id: UUID) -> None:
    """Move pending observations into the target source's file."""
    if source_id == target_source_id:
        return

    source = directory / f"{source_id}.parquet"
    target = directory / f"{target_source_id}.parquet"
    rows = read_observations(source)
    pending, remaining = [], []
    for row in rows:
        if row["assignment"] == PhotometryAssignment.UNASSIGNED:
            pending.append(row | {"source_id": str(target_source_id)})
        else:
            remaining.append(row)

    if pending:
        write_observations(target, read_observations(target) + pending)
        write_observations(source, remaining)
