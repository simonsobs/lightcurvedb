"""Flux summaries for the SQL observation stores."""

from uuid import UUID

from lightcurvedb.models.flags import CATALOG_ASSIGNMENTS
from lightcurvedb.models.flux_filter import (
    FLUX_STATISTIC_COLUMNS,
    FluxFilter,
    FluxSummary,
)
from lightcurvedb.models.instrument import band_name

KEY = "source_id, frequency"
ARRAY_KEY = "source_id, frequency, module"
MEASUREMENT_COLUMNS = "source_id, module, frequency, time, flux, flux_err, assignment, flags, flag_overrides"
ELIGIBLE = f"""assignment IN {tuple(map(int, CATALOG_ASSIGNMENTS))}
    AND (flags & ~flag_overrides) = 0 AND abs(flux) <= 1.7976931348623157e308"""
WEIGHT = """CASE WHEN flux_err > 0 AND flux_err <= 1.7976931348623157e308
    THEN 1.0 / NULLIF(CAST(flux_err AS DOUBLE PRECISION) * flux_err, 0.0)
    END"""
VALID_WEIGHT = f"({WEIGHT}) BETWEEN 1.0e-300 AND 1.0e300"
WEIGHTED_MEAN = "case when weighted_sample_count > 0 then weighted_flux_sum / nullif(weight_sum, 0) end"
STATISTIC_COLUMNS = {
    "latest_flux_mjy": "DOUBLE PRECISION",
    "weight_sum": "DOUBLE PRECISION",
    "weighted_flux_sum": "DOUBLE PRECISION",
    "weighted_sample_count": "BIGINT",
}
STATISTIC_INDEXES = f"""
CREATE INDEX IF NOT EXISTS idx_source_band_flux_summary_latest
    ON source_band_flux_summary (frequency, latest_flux_mjy) WHERE latest_flux_mjy IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_source_band_flux_summary_weighted
    ON source_band_flux_summary (frequency, ({WEIGHTED_MEAN}));
"""
BACKFILL_STATISTICS = f"""
WITH pending AS MATERIALIZED (
    SELECT {KEY} FROM source_band_flux_summary WHERE weighted_sample_count IS NULL
), totals AS (
    SELECT {KEY}, SUM({WEIGHT}) AS weight_sum, SUM(flux * ({WEIGHT})) AS weighted_flux_sum,
           COUNT(*) AS weighted_sample_count
    FROM pending JOIN flux_measurements USING ({KEY})
    WHERE {ELIGIBLE} AND {VALID_WEIGHT}
    GROUP BY {KEY}
)
UPDATE source_band_flux_summary AS cache
SET weight_sum = COALESCE(totals.weight_sum, 0),
    weighted_flux_sum = COALESCE(totals.weighted_flux_sum, 0),
    weighted_sample_count = COALESCE(totals.weighted_sample_count, 0),
    dirty = TRUE
FROM pending LEFT JOIN totals USING ({KEY})
WHERE cache.source_id = pending.source_id AND cache.frequency = pending.frequency
"""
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


def update_totals(contributions: str) -> str:
    # Sum signed contributions and reset rounding residue when the band has no weights.
    return f"""
INSERT INTO source_band_flux_summary ({KEY}, weight_sum, weighted_flux_sum, weighted_sample_count)
{contributions}
ON CONFLICT ({KEY}) DO UPDATE
SET weighted_sample_count = COALESCE(source_band_flux_summary.weighted_sample_count, 0)
        + excluded.weighted_sample_count,
    weight_sum = CASE
        WHEN COALESCE(source_band_flux_summary.weighted_sample_count, 0)
            + excluded.weighted_sample_count = 0 THEN 0
        ELSE COALESCE(source_band_flux_summary.weight_sum, 0) + excluded.weight_sum
    END,
    weighted_flux_sum = CASE
        WHEN COALESCE(source_band_flux_summary.weighted_sample_count, 0)
            + excluded.weighted_sample_count = 0 THEN 0
        ELSE COALESCE(source_band_flux_summary.weighted_flux_sum, 0) + excluded.weighted_flux_sum
    END,
    dirty = TRUE
"""


def contribution(row: str, sign: int) -> str:
    return f"""
SELECT {KEY}, {sign} AS sign,
       CASE WHEN {VALID_WEIGHT} THEN {WEIGHT} ELSE 0 END AS weight,
       flux
FROM {row} WHERE {ELIGIBLE}
"""


def sqlite_delta(row: str, sign: int) -> str:
    columns = (
        "source_id",
        "frequency",
        "flux",
        "flux_err",
        "assignment",
        "flags",
        "flag_overrides",
    )
    record = ", ".join(f"{row}.{column} AS {column}" for column in columns)
    changed = contribution(f"(SELECT {record})", sign)
    return update_totals(f"""
SELECT {KEY}, sign * weight, sign * flux * weight,
       CASE WHEN weight > 0 THEN sign ELSE 0 END
FROM ({changed})
WHERE TRUE
""")


SQLITE_SCHEMA = cache_schema("TEXT", "TEXT")
SQLITE_TRIGGERS = f"""
DROP TRIGGER IF EXISTS source_band_flux_summary_insert;
DROP TRIGGER IF EXISTS source_band_flux_summary_delete;
DROP TRIGGER IF EXISTS source_band_flux_summary_update;
CREATE TRIGGER source_band_flux_summary_insert AFTER INSERT ON flux_measurements
BEGIN {sqlite_delta("NEW", 1)}; END;
CREATE TRIGGER source_band_flux_summary_delete AFTER DELETE ON flux_measurements
BEGIN {sqlite_delta("OLD", -1)}; END;
CREATE TRIGGER source_band_flux_summary_update
AFTER UPDATE OF {MEASUREMENT_COLUMNS} ON flux_measurements
BEGIN {sqlite_delta("OLD", -1)}; {sqlite_delta("NEW", 1)}; END;
"""

SEED = f"""
INSERT INTO source_band_flux_summary ({KEY})
SELECT DISTINCT {KEY} FROM flux_measurements
WHERE NOT EXISTS (SELECT 1 FROM source_band_flux_summary) AND {ELIGIBLE}
ON CONFLICT ({KEY}) DO NOTHING
"""


def refresh_query(*, postgres: bool, timescale: bool = False) -> str:
    start = (
        "date_bin(interval '30 days', latest, timestamptz '2000-01-03 00:00:00Z')"
        if postgres
        else """date(latest, printf('-%d days', ((CAST(julianday(date(latest)) -
               julianday('2000-01-03') AS INTEGER) % 30) + 30) % 30)) || 'T00:00:00.000000+00:00'"""
    )
    recent = f"""
        f.source_id = b.source_id AND f.frequency = b.frequency
        AND f.time BETWEEN b.window_start AND b.latest
        AND f.time >= (SELECT MIN(window_start) FROM bounds)
        AND f.time <= (SELECT MAX(latest) FROM bounds)
        AND {ELIGIBLE}
    """
    if postgres:
        observations = f"""
        JOIN LATERAL (
            SELECT module, flux FROM flux_measurements f WHERE {recent} OFFSET 0
        ) f ON TRUE
        """
    else:
        observations = (
            "CROSS JOIN flux_measurements f INDEXED BY idx_flux_summary_source_band_time "
            f"WHERE {recent}"
        )
    latest = f"""
        SELECT {{column}} FROM flux_measurements f
        WHERE f.source_id = d.source_id AND f.frequency = d.frequency AND {ELIGIBLE}
        ORDER BY time DESC, measurement_id DESC LIMIT 1
    """
    median_ctes = (
        ""
        if timescale
        else f""",
bounds AS MATERIALIZED (
    SELECT *, {start} AS window_start FROM latest_observations WHERE latest IS NOT NULL
),
ranked AS (
    SELECT b.source_id, b.frequency, f.module, f.flux,
           ROW_NUMBER() OVER (PARTITION BY b.source_id, b.frequency, f.module ORDER BY f.flux) AS rank,
           COUNT(*) OVER (PARTITION BY b.source_id, b.frequency, f.module) AS n
    FROM bounds b {observations}
),
array_medians AS (
    SELECT {ARRAY_KEY}, AVG(flux) AS median_mjy, MAX(n) AS sample_count
    FROM ranked WHERE rank BETWEEN (n + 1) / 2 AND (n + 2) / 2
    GROUP BY {ARRAY_KEY}
),
medians AS (
    SELECT {KEY}, AVG(median_mjy) AS median_mjy,
           SUM(sample_count) AS sample_count
    FROM array_medians GROUP BY {KEY}
)
"""
    )
    median_values = (
        ""
        if timescale
        else """
    median_mjy = medians.median_mjy,
    sample_count = medians.sample_count,
"""
    )
    median_join = "" if timescale else f"LEFT JOIN medians USING ({KEY})"
    return f"""
WITH dirty AS MATERIALIZED (
    SELECT {KEY} FROM source_band_flux_summary WHERE dirty
),
latest_observations AS MATERIALIZED (
    SELECT d.*, ({latest.format(column="time")}) AS latest,
                ({latest.format(column="flux")}) AS latest_flux_mjy
    FROM dirty d
){median_ctes}
UPDATE source_band_flux_summary AS cache
SET {median_values}
    window_end = latest_observations.latest,
    latest_flux_mjy = latest_observations.latest_flux_mjy,
    dirty = FALSE
FROM latest_observations {median_join}
WHERE cache.source_id = latest_observations.source_id
  AND cache.frequency = latest_observations.frequency
"""


def postgres_refresh_trigger(
    event: str, transition: str, affected: str, *, timescale: bool
) -> str:
    name = f"refresh_source_band_flux_{event.lower()}"
    deltas = update_totals(f"""
        SELECT {KEY}, SUM(sign * weight), SUM(sign * flux * weight),
               SUM(CASE WHEN weight > 0 THEN sign ELSE 0 END)
        FROM ({affected}) AS changes
        GROUP BY {KEY} ORDER BY {KEY}
    """)
    return f"""
CREATE OR REPLACE FUNCTION {name}() RETURNS trigger AS $$
BEGIN
    {deltas};
    {refresh_query(postgres=True, timescale=timescale)};
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
CREATE OR REPLACE TRIGGER {name}
AFTER {event} ON flux_measurements REFERENCING {transition}
FOR EACH STATEMENT EXECUTE FUNCTION {name}();
"""


def postgres_schema(*, timescale: bool) -> str:
    return (
        cache_schema("TIMESTAMPTZ", "UUID")
        + "\n".join(
            f"ALTER TABLE source_band_flux_summary ADD COLUMN IF NOT EXISTS {column} {kind};"
            for column, kind in STATISTIC_COLUMNS.items()
        )
        + "\n"
        + STATISTIC_INDEXES
        + "DROP TRIGGER IF EXISTS source_band_flux_summary_change ON flux_measurements;"
        + postgres_refresh_trigger(
            "INSERT",
            "NEW TABLE AS new_rows",
            contribution("new_rows", 1),
            timescale=timescale,
        )
        + postgres_refresh_trigger(
            "UPDATE",
            "OLD TABLE AS old_rows NEW TABLE AS new_rows",
            f"{contribution('old_rows', -1)} UNION ALL {contribution('new_rows', 1)}",
            timescale=timescale,
        )
        + postgres_refresh_trigger(
            "DELETE",
            "OLD TABLE AS old_rows",
            contribution("old_rows", -1),
            timescale=timescale,
        )
    )


def summary_query(filters: FluxFilter, *, postgres: bool, timescale: bool = False):
    marker = "%s" if postgres else "?"
    statistic = FLUX_STATISTIC_COLUMNS[filters.flux_statistic]
    median = "summary.median_mjy"
    sample_count = "summary.sample_count"
    monthly_join = ""
    if timescale:
        # window_end records the latest usable observation, which identifies its bucket.
        median = "monthly.median_mjy"
        sample_count = "NULL"
        monthly_join = """
            LEFT JOIN LATERAL (
                SELECT AVG(median_flux) AS median_mjy
                FROM flux_monthly
                WHERE source_id = summary.source_id AND frequency = summary.frequency
                    AND bucket = time_bucket('30 days', summary.window_end)
                    AND abs(median_flux) <= 1.7976931348623157e308
            ) monthly ON TRUE
        """
    query = f"""
        SELECT * FROM (
            SELECT summary.source_id, summary.frequency, {median} AS median_mjy,
                   window_end, {sample_count} AS sample_count,
                   ({WEIGHTED_MEAN}) AS weighted_mean_mjy,
                   latest_flux_mjy, weighted_sample_count
            FROM source_band_flux_summary summary {monthly_join}
            WHERE latest_flux_mjy IS NOT NULL
        ) AS available WHERE {"TRUE" if filters.flux_frequency is None else f"{statistic} IS NOT NULL"}
    """
    parameters = []
    for column, operator, value in (
        ("frequency", "=", filters.flux_frequency),
        (statistic, ">=", filters.min_flux_mjy),
        (statistic, "<=", filters.max_flux_mjy),
    ):
        if value is not None:
            query += f" AND {column} {operator} {marker}"
            parameters.append(value)
    return query, parameters


def summaries_by_source(rows) -> dict[UUID, dict[str, FluxSummary]]:
    result = {}
    for key, frequency, median, end, count, weighted_mean, latest, total in rows:
        result.setdefault(UUID(str(key)), {})[band_name(frequency)] = FluxSummary(
            median_mjy=median,
            weighted_mean_mjy=weighted_mean,
            latest_flux_mjy=latest,
            window_end=end,
            sample_count=count,
            weighted_sample_count=total,
        )
    return result
