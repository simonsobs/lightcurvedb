"""
PostgreSQL schema for Flux Measurement Table
"""

HISTORICAL_EXTRACTION_RUNS_TABLE = """
CREATE TABLE IF NOT EXISTS historical_extraction_runs (
    extraction_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id UUID NOT NULL REFERENCES sources(source_id),
    status TEXT NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS idx_historical_extraction_runs_status
    ON historical_extraction_runs (status, created_at, extraction_id);
"""

SOURCES_TABLE = """
CREATE TABLE IF NOT EXISTS sources (
    source_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    socat_id UUID UNIQUE,
    name TEXT,
    ra DOUBLE PRECISION CHECK (ra IS NULL OR (ra >= -180 AND ra <= 180)),
    dec DOUBLE PRECISION CHECK (dec IS NULL OR (dec >= -90 AND dec <= 90)),
    flux_mjy DOUBLE PRECISION,
    monitored BOOLEAN NOT NULL DEFAULT FALSE,
    pointing BOOLEAN NOT NULL DEFAULT FALSE,
    variable BOOLEAN NOT NULL DEFAULT FALSE,
    extra JSONB,
    properties JSONB
);

CREATE INDEX IF NOT EXISTS idx_sources_name ON sources (name);
CREATE INDEX IF NOT EXISTS idx_sources_socat_id ON sources (socat_id);
CREATE INDEX IF NOT EXISTS idx_sources_position ON sources (ra, dec) WHERE ra IS NOT NULL AND dec IS NOT NULL;
"""

INSTRUMENTS_TABLE = """
CREATE TABLE IF NOT EXISTS instruments (
    frequency INTEGER NOT NULL,
    module TEXT NOT NULL,
    telescope TEXT NOT NULL,
    instrument TEXT NOT NULL,
    details JSONB,
    PRIMARY KEY (frequency, module)
);
"""


FLUX_MEASUREMENTS_TABLE = """
CREATE TABLE IF NOT EXISTS flux_measurements (
    measurement_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    frequency INTEGER NOT NULL,
    module TEXT NOT NULL,

    source_id UUID REFERENCES sources(source_id),

    time TIMESTAMPTZ NOT NULL,

    ra REAL NOT NULL CHECK (ra >= -180 AND ra <= 180),
    dec REAL NOT NULL CHECK (dec >= -90 AND dec <= 90),
    ra_uncertainty REAL,
    dec_uncertainty REAL,
    
    flux REAL NOT NULL,
    flux_err REAL,
    flags BIGINT NOT NULL DEFAULT 0,
    flag_overrides BIGINT NOT NULL DEFAULT 0,
    extra JSONB,

    FOREIGN KEY (frequency, module) REFERENCES instruments(frequency, module)
)
"""

FLUX_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_flux_source_id
    ON flux_measurements (source_id);

CREATE INDEX IF NOT EXISTS idx_flux_time
    ON flux_measurements (time DESC);
"""

FLUX_MAP_PROVENANCE_COLUMNS = """
ALTER TABLE flux_measurements
    ADD COLUMN IF NOT EXISTS map_id UUID,
    ADD COLUMN IF NOT EXISTS map_type TEXT,
    ADD COLUMN IF NOT EXISTS mapcat_catalog TEXT,
    ADD COLUMN IF NOT EXISTS photometry_product TEXT;
"""

FLUX_MAP_PROVENANCE_UNIQUE_INDEX = """
CREATE UNIQUE INDEX IF NOT EXISTS idx_flux_source_map_product
    ON flux_measurements (source_id, mapcat_catalog, photometry_product, map_type, map_id)
    WHERE map_id IS NOT NULL;
"""

UNASSIGNED_SOURCES_TABLE = """
CREATE TABLE IF NOT EXISTS unassigned_sources (
    source_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ra DOUBLE PRECISION NOT NULL CHECK (ra >= -180 AND ra <= 180),
    dec DOUBLE PRECISION NOT NULL CHECK (dec >= -90 AND dec <= 90),
    first_seen TIMESTAMPTZ NOT NULL,
    last_seen TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'unmatched' CHECK (
        status IN ('unmatched', 'merged', 'external_match', 'novel', 'noise')
    ),
    version INTEGER NOT NULL DEFAULT 1 CHECK (version > 0),
    reviewed_by TEXT,
    reviewed_at TIMESTAMPTZ,
    review_metadata JSONB,
    extra JSONB
);

CREATE INDEX IF NOT EXISTS idx_unassigned_sources_status
    ON unassigned_sources (status, last_seen DESC);

CREATE INDEX IF NOT EXISTS idx_unassigned_sources_position
    ON unassigned_sources (ra, dec);
"""

UNASSIGNED_FLUX_MEASUREMENTS_TABLE = """
CREATE TABLE IF NOT EXISTS unassigned_flux_measurements (
    measurement_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    frequency INTEGER NOT NULL,
    module TEXT NOT NULL,

    source_id UUID NOT NULL REFERENCES unassigned_sources(source_id),
    time TIMESTAMPTZ NOT NULL,

    ra REAL NOT NULL CHECK (ra >= -180 AND ra <= 180),
    dec REAL NOT NULL CHECK (dec >= -90 AND dec <= 90),
    ra_uncertainty REAL,
    dec_uncertainty REAL,

    flux REAL NOT NULL,
    flux_err REAL,
    flags BIGINT NOT NULL DEFAULT 0,
    flag_overrides BIGINT NOT NULL DEFAULT 0,
    extra JSONB,

    FOREIGN KEY (frequency, module) REFERENCES instruments(frequency, module)
);

CREATE INDEX IF NOT EXISTS idx_unassigned_flux_source_id
    ON unassigned_flux_measurements (source_id);

CREATE INDEX IF NOT EXISTS idx_unassigned_flux_time
    ON unassigned_flux_measurements (time DESC);
"""

CUTOUT_SCHEMA = """
CREATE TABLE IF NOT EXISTS cutouts (
    measurement_id UUID PRIMARY KEY REFERENCES flux_measurements(measurement_id),

    source_id UUID REFERENCES sources(source_id),

    frequency INTEGER NOT NULL,
    module TEXT NOT NULL,

    data real[][] NOT NULL,
    time TIMESTAMPTZ NOT NULL,
    units TEXT NOT NULL,
    flags BIGINT NOT NULL DEFAULT 0,
    flag_overrides BIGINT NOT NULL DEFAULT 0,

    FOREIGN KEY (frequency, module) REFERENCES instruments(frequency, module)
)
"""

CUTOUT_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_cutouts_measurement_id
    ON cutouts (measurement_id);
"""
