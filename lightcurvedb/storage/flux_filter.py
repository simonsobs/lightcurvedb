"""Windowed medians and cache invalidation for the SQL observation stores."""

from uuid import UUID

from lightcurvedb.models.flags import CATALOG_ASSIGNMENTS
from lightcurvedb.models.flux_filter import FluxFilter, FluxSummary
from lightcurvedb.models.instrument import band_name

KEY = "source_id, frequency"
ARRAY_KEY = "source_id, frequency, module"
MEASUREMENT_COLUMNS = (
    "source_id, module, frequency, time, flux, assignment, flags, flag_overrides"
)
ELIGIBLE = f"""assignment IN {tuple(map(int, CATALOG_ASSIGNMENTS))}
    AND (flags & ~flag_overrides) = 0 AND abs(flux) <= 1.7976931348623157e308"""
INDEXES = """
CREATE INDEX IF NOT EXISTS idx_source_band_flux_summary_median
    ON source_band_flux_summary (frequency, median_mjy) WHERE median_mjy IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_flux_summary_source_band_time
    ON flux_measurements (source_id, frequency, time);
"""


def cache_schema(time_type: str, id_type: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS source_band_flux_summary (
    source_id {id_type} NOT NULL,
    frequency INTEGER NOT NULL,
    dirty BOOLEAN NOT NULL DEFAULT TRUE,
    median_mjy DOUBLE PRECISION,
    window_end {time_type},
    sample_count BIGINT,
    PRIMARY KEY ({KEY})
);
CREATE INDEX IF NOT EXISTS idx_source_band_flux_summary_dirty
    ON source_band_flux_summary ({KEY}) WHERE dirty;
{INDEXES}
"""


def invalidate(row: str) -> str:
    return f"""INSERT INTO source_band_flux_summary ({KEY})
        VALUES ({row}.source_id, {row}.frequency)
        ON CONFLICT ({KEY}) DO UPDATE SET dirty = TRUE;"""


SQLITE_SCHEMA = (
    cache_schema("TEXT", "TEXT")
    + f"""
CREATE TRIGGER IF NOT EXISTS source_band_flux_summary_insert AFTER INSERT ON flux_measurements
BEGIN {invalidate("NEW")} END;
CREATE TRIGGER IF NOT EXISTS source_band_flux_summary_delete AFTER DELETE ON flux_measurements
BEGIN {invalidate("OLD")} END;
CREATE TRIGGER IF NOT EXISTS source_band_flux_summary_update
AFTER UPDATE OF {MEASUREMENT_COLUMNS} ON flux_measurements
BEGIN {invalidate("OLD")} {invalidate("NEW")} END;
"""
)

SEED = f"""
INSERT INTO source_band_flux_summary ({KEY})
SELECT DISTINCT {KEY} FROM flux_measurements
WHERE NOT EXISTS (SELECT 1 FROM source_band_flux_summary) AND {ELIGIBLE}
ON CONFLICT ({KEY}) DO NOTHING
"""


def refresh_query(*, postgres: bool) -> str:
    start = (
        "latest - interval '720 hours'"
        if postgres
        else "date(latest, '-30 days') || substr(latest, 11)"
    )
    recent = f"""
        f.source_id = b.source_id AND f.frequency = b.frequency
        AND f.time BETWEEN b.window_start AND b.latest
        AND f.time >= (SELECT MIN(window_start) FROM bounds)
        AND f.time <= (SELECT MAX(latest) FROM bounds)
        AND {ELIGIBLE}
    """
    if postgres:
        # Keep the window lookup parameterized by source and band.
        observations = f"""
        JOIN LATERAL (
            SELECT module, flux FROM flux_measurements f WHERE {recent} OFFSET 0
        ) f ON TRUE
        """
    else:
        # SQLite preserves CROSS JOIN order so it can seek into each time range.
        observations = (
            "CROSS JOIN flux_measurements f INDEXED BY idx_flux_summary_source_band_time "
            f"WHERE {recent}"
        )
    return f"""
WITH dirty AS MATERIALIZED (
    SELECT {KEY} FROM source_band_flux_summary WHERE dirty
),
latest_observations AS MATERIALIZED (
    SELECT d.*, (
        SELECT time FROM flux_measurements f
        WHERE f.source_id = d.source_id AND f.frequency = d.frequency AND {ELIGIBLE}
        ORDER BY time DESC LIMIT 1
    ) AS latest
    FROM dirty d
),
bounds AS MATERIALIZED (
    SELECT *, {start} AS window_start FROM latest_observations WHERE latest IS NOT NULL
),
ranked AS (
    SELECT b.source_id, b.frequency, f.module, f.flux, b.latest,
           ROW_NUMBER() OVER (PARTITION BY b.source_id, b.frequency, f.module ORDER BY f.flux) AS rank,
           COUNT(*) OVER (PARTITION BY b.source_id, b.frequency, f.module) AS n
    FROM bounds b {observations}
),
array_medians AS (
    SELECT {ARRAY_KEY}, AVG(flux) AS median_mjy, MAX(latest) AS window_end, MAX(n) AS sample_count
    FROM ranked WHERE rank BETWEEN (n + 1) / 2 AND (n + 2) / 2
    GROUP BY {ARRAY_KEY}
),
medians AS (
    SELECT {KEY}, AVG(median_mjy) AS median_mjy, MAX(window_end) AS window_end,
           SUM(sample_count) AS sample_count
    FROM array_medians GROUP BY {KEY}
)
UPDATE source_band_flux_summary AS cache
SET median_mjy = medians.median_mjy, window_end = medians.window_end,
    sample_count = medians.sample_count, dirty = FALSE
FROM dirty LEFT JOIN medians USING ({KEY})
WHERE cache.source_id = dirty.source_id AND cache.frequency = dirty.frequency
"""


def postgres_refresh_trigger(event: str, transition: str, affected: str) -> str:
    name = f"refresh_source_band_flux_{event.lower()}"
    return f"""
CREATE OR REPLACE FUNCTION {name}() RETURNS trigger AS $$
BEGIN
    INSERT INTO source_band_flux_summary ({KEY})
    SELECT {KEY} FROM ({affected}) affected ORDER BY {KEY}
    ON CONFLICT ({KEY}) DO UPDATE SET dirty = TRUE;
    {refresh_query(postgres=True)};
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
CREATE OR REPLACE TRIGGER {name}
AFTER {event} ON flux_measurements REFERENCING {transition}
FOR EACH STATEMENT EXECUTE FUNCTION {name}();
"""


POSTGRES_SCHEMA = (
    cache_schema("TIMESTAMPTZ", "UUID")
    + "DROP TRIGGER IF EXISTS source_band_flux_summary_change ON flux_measurements;"
    + postgres_refresh_trigger(
        "INSERT",
        "NEW TABLE AS new_rows",
        f"SELECT DISTINCT {KEY} FROM new_rows WHERE {ELIGIBLE}",
    )
    + postgres_refresh_trigger(
        "UPDATE",
        "OLD TABLE AS old_rows NEW TABLE AS new_rows",
        f"SELECT {KEY} FROM old_rows WHERE {ELIGIBLE} UNION SELECT {KEY} FROM new_rows WHERE {ELIGIBLE}",
    )
    + postgres_refresh_trigger(
        "DELETE",
        "OLD TABLE AS old_rows",
        f"SELECT DISTINCT {KEY} FROM old_rows WHERE {ELIGIBLE}",
    )
)


def summary_query(filters: FluxFilter, *, postgres: bool):
    marker = "%s" if postgres else "?"
    query = (
        f"SELECT {KEY}, median_mjy, window_end, sample_count FROM source_band_flux_summary"
        " WHERE median_mjy IS NOT NULL"
    )
    parameters = []
    for column, operator, value in (
        ("frequency", "=", filters.flux_frequency),
        ("median_mjy", ">=", filters.min_flux_mjy),
        ("median_mjy", "<=", filters.max_flux_mjy),
    ):
        if value is not None:
            query += f" AND {column} {operator} {marker}"
            parameters.append(value)
    return query, parameters


def summaries_by_source(rows) -> dict[UUID, dict[str, FluxSummary]]:
    result = {}
    for key, frequency, median, end, count in rows:
        result.setdefault(UUID(str(key)), {})[band_name(frequency)] = FluxSummary(
            median_mjy=median, window_end=end, sample_count=count
        )
    return result
