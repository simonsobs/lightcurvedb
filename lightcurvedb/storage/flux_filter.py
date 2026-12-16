"""Windowed medians and cache invalidation for the SQL observation stores."""

from datetime import UTC
from uuid import UUID

from lightcurvedb.models.flags import CATALOG_ASSIGNMENTS
from lightcurvedb.models.flux_filter import FluxFilter, FluxSummary

KEY = "source_id, module, frequency"
MEASUREMENT_COLUMNS = (
    "source_id, module, frequency, time, flux, assignment, flags, flag_overrides"
)
ELIGIBLE = f"""assignment IN {tuple(map(int, CATALOG_ASSIGNMENTS))}
    AND (flags & ~flag_overrides) = 0 AND abs(flux) <= 1.7976931348623157e308"""
INDEXES = """
CREATE INDEX IF NOT EXISTS idx_flux_summary_series_time
    ON flux_measurements (module, frequency, time);
CREATE INDEX IF NOT EXISTS idx_flux_summary_source_series_time
    ON flux_measurements (source_id, module, frequency, time);
"""


def cache_schema(time_type: str, id_type: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS source_flux_summary (
    source_id {id_type} NOT NULL,
    module TEXT NOT NULL,
    frequency INTEGER NOT NULL,
    dirty BOOLEAN NOT NULL DEFAULT TRUE,
    median_mjy DOUBLE PRECISION,
    window_end {time_type},
    sample_count BIGINT,
    PRIMARY KEY ({KEY})
);
CREATE INDEX IF NOT EXISTS idx_source_flux_summary_dirty
    ON source_flux_summary ({KEY}) WHERE dirty;
{INDEXES}
"""


def invalidate(row: str) -> str:
    return f"""INSERT INTO source_flux_summary ({KEY})
        VALUES ({row}.source_id, {row}.module, {row}.frequency)
        ON CONFLICT ({KEY}) DO UPDATE SET dirty = TRUE;"""


SQLITE_SCHEMA = (
    cache_schema("TEXT", "TEXT")
    + f"""
CREATE TRIGGER IF NOT EXISTS source_flux_summary_insert AFTER INSERT ON flux_measurements
BEGIN {invalidate("NEW")} END;
CREATE TRIGGER IF NOT EXISTS source_flux_summary_delete AFTER DELETE ON flux_measurements
BEGIN {invalidate("OLD")} END;
CREATE TRIGGER IF NOT EXISTS source_flux_summary_update
AFTER UPDATE OF {MEASUREMENT_COLUMNS} ON flux_measurements
BEGIN {invalidate("OLD")} {invalidate("NEW")} END;
"""
)

POSTGRES_SCHEMA = (
    cache_schema("TIMESTAMPTZ", "UUID")
    + f"""
CREATE OR REPLACE FUNCTION mark_source_flux_summary_dirty() RETURNS trigger AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN {invalidate("OLD")} END IF;
    IF TG_OP <> 'DELETE' THEN {invalidate("NEW")} END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
CREATE OR REPLACE TRIGGER source_flux_summary_change
AFTER INSERT OR UPDATE OF {MEASUREMENT_COLUMNS} OR DELETE ON flux_measurements
FOR EACH ROW EXECUTE FUNCTION mark_source_flux_summary_dirty();
"""
)

SEED = f"""
INSERT INTO source_flux_summary ({KEY})
SELECT DISTINCT {KEY} FROM flux_measurements
WHERE NOT EXISTS (SELECT 1 FROM source_flux_summary) AND {ELIGIBLE}
ON CONFLICT ({KEY}) DO NOTHING
"""


def median_ctes(input_query: str, default_start: str | None = None) -> str:
    window = """
        SELECT *, MAX(time) OVER (PARTITION BY source_id, module, frequency) AS latest
        FROM eligible
    """
    scope = f"WHERE time >= {default_start}" if default_start else ""
    return f"""
eligible AS ({input_query}),
anchored AS ({window}),
ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY {KEY} ORDER BY flux) AS rank,
              COUNT(*) OVER (PARTITION BY {KEY}) AS n
    FROM anchored {scope}
),
medians AS (
    SELECT {KEY}, AVG(flux) AS median_mjy, MAX(latest) AS window_end, MAX(n) AS sample_count
    FROM ranked WHERE rank BETWEEN (n + 1) / 2 AND (n + 2) / 2
    GROUP BY {KEY}
)
"""


def refresh_query(series_clause: str, *, postgres: bool) -> str:
    lock = " ORDER BY source_id, module, frequency FOR UPDATE" if postgres else ""
    start = (
        "latest - interval '720 hours'"
        if postgres
        else "date(latest, '-30 days') || substr(latest, 11)"
    )
    input_query = f"""
        SELECT f.* FROM flux_measurements f JOIN dirty USING ({KEY})
        WHERE {ELIGIBLE}
    """
    return f"""
WITH dirty AS MATERIALIZED (
    SELECT {KEY} FROM source_flux_summary WHERE dirty {series_clause}{lock}
), {median_ctes(input_query, start)}
UPDATE source_flux_summary AS cache
SET median_mjy = medians.median_mjy, window_end = medians.window_end,
    sample_count = medians.sample_count, dirty = FALSE
FROM dirty LEFT JOIN medians USING ({KEY})
WHERE cache.source_id = dirty.source_id
  AND cache.module = dirty.module AND cache.frequency = dirty.frequency
"""


def summary_queries(filters: FluxFilter, *, postgres: bool):
    marker = "%s" if postgres else "?"
    series = filters.series
    series_clause = f"AND module = {marker} AND frequency = {marker}" if series else ""
    series_parameters = list(series or ())
    refresh = None
    parameters = series_parameters.copy()
    if filters.flux_start is None:
        refresh = refresh_query(series_clause, postgres=postgres)
        prefix = ""
        table = "source_flux_summary"
        bounds = series_clause
    else:
        times = [t.astimezone(UTC) for t in (filters.flux_start, filters.flux_end)]
        parameters.extend(
            times if postgres else [t.isoformat(timespec="microseconds") for t in times]
        )
        input_query = f"SELECT * FROM flux_measurements WHERE {ELIGIBLE} {series_clause} AND time >= {marker} AND time < {marker}"
        prefix = "WITH " + median_ctes(input_query)
        table = "medians"
        bounds = ""
    for value, operator in ((filters.min_flux_mjy, ">="), (filters.max_flux_mjy, "<=")):
        if value is not None:
            bounds += f" AND median_mjy {operator} {marker}"
            parameters.append(value)
    query = f"{prefix} SELECT {KEY}, median_mjy, window_end, sample_count FROM {table} WHERE median_mjy IS NOT NULL {bounds}"
    return refresh, series_parameters, query, parameters


def summaries_by_source(rows) -> dict[UUID, dict[str, FluxSummary]]:
    result = {}
    for key, module, frequency, median, end, count in rows:
        result.setdefault(UUID(str(key)), {})[f"{module}_{frequency}"] = FluxSummary(
            median_mjy=median, window_end=end, sample_count=count
        )
    return result
