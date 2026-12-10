"""Write the shared source catalog to a portable SQLite file."""

import sqlite3
from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing, contextmanager
from datetime import datetime
from math import isnan
from pathlib import Path
from uuid import UUID

from lightcurvedb.models.source_catalog import SOURCE_TABLES
from lightcurvedb.storage.source_queries import utc_timestamp
from lightcurvedb.storage.sqlite.catalog_schema import SOURCE_CATALOG

CATALOG_COLUMNS = {
    table: tuple(model.model_fields) for table, (model, _) in SOURCE_TABLES.items()
}
CATALOG_JSON_COLUMNS = {"extra", "properties", "review_metadata", "config"}
CATALOG_BATCH_SIZE = 8192


@contextmanager
def sqlite_catalog_file(path: Path) -> Iterator[sqlite3.Connection]:
    """Create the native catalog schema and commit the whole export together."""
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA foreign_keys = ON")
        db.executescript("BEGIN;\n" + SOURCE_CATALOG)
        yield db


def catalog_value(column: str, value: object) -> object:
    """Bind catalog values without losing IDs, UTC precision, or NaN flux."""
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        timestamp = utc_timestamp(value)
        return timestamp if column == "time" else timestamp.replace(" ", "T", 1)
    if column == "flux_mjy" and isinstance(value, float) and isnan(value):
        # SQLite binds floating NaN as NULL. The catalog model parses this value as NaN.
        return "NaN"
    return value


def insert_catalog_rows(
    db: sqlite3.Connection, table: str, rows: Iterable[Sequence[object]]
) -> None:
    """Insert rows in model column order with serialized JSON text."""
    columns = CATALOG_COLUMNS[table]
    markers = ", ".join("?" for _ in columns)
    db.executemany(
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({markers})",
        (
            tuple(catalog_value(column, value) for column, value in zip(columns, row))
            for row in rows
        ),
    )
