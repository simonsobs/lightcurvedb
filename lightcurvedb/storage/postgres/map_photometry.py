"""SQL shared by the PostgreSQL and TimescaleDB map photometry writers."""

import json

from psycopg import AsyncCursor

MAP_PHOTOMETRY_WHERE = """
    source_id = %(source_id)s AND mapcat_catalog = %(mapcat_catalog)s
    AND photometry_product = %(photometry_product)s AND map_type = %(map_type)s
    AND map_id = %(map_id)s
"""

INSERT_MAP_MEASUREMENT = """
    INSERT INTO flux_measurements (
        measurement_id, frequency, module, source_id, time, ra, dec,
        ra_uncertainty, dec_uncertainty, flux, flux_err, extra, flags, flag_overrides,
        assignment, map_id, map_type, mapcat_catalog, photometry_product
    ) VALUES (
        %(measurement_id)s, %(frequency)s, %(module)s, %(source_id)s, %(time)s,
        %(ra)s, %(dec)s, %(ra_uncertainty)s, %(dec_uncertainty)s,
        %(flux)s, %(flux_err)s, %(extra)s, %(flags)s, %(flag_overrides)s,
        %(assignment)s, %(map_id)s, %(map_type)s, %(mapcat_catalog)s, %(photometry_product)s
    )
"""


async def lock_map_photometry(cursor: AsyncCursor, params: dict) -> None:
    identity = json.dumps(
        [
            str(params[name])
            for name in (
                "source_id",
                "mapcat_catalog",
                "photometry_product",
                "map_type",
                "map_id",
            )
        ]
    )
    await cursor.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"map_photometry:{identity}",),
    )


async def find_map_measurement(cursor: AsyncCursor, params: dict) -> tuple | None:
    await cursor.execute(
        "SELECT measurement_id FROM flux_measurements WHERE " + MAP_PHOTOMETRY_WHERE,
        params,
    )
    return await cursor.fetchone()
