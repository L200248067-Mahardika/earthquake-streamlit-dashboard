-- Role 2: Supabase PostgreSQL warehouse schema / migration.
-- Run in the Supabase SQL Editor before running the Colab notebook.
-- Non-destructive: no DROP TABLE statements are used.
-- If legacy columns already exist with different types, inspect and migrate them
-- explicitly before applying constraints; do not drop/recreate demo data.

CREATE TABLE IF NOT EXISTS public.pipeline_audit (
    run_id UUID PRIMARY KEY,
    window_start_utc TIMESTAMPTZ NOT NULL,
    window_end_utc TIMESTAMPTZ NOT NULL,
    raw_count BIGINT NOT NULL DEFAULT 0,
    clean_count BIGINT NOT NULL DEFAULT 0,
    rejected_count BIGINT NOT NULL DEFAULT 0,
    execution_duration_sec DOUBLE PRECISION,
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    error_message TEXT,
    CONSTRAINT pipeline_audit_window_check CHECK (window_end_utc >= window_start_utc)
);

-- Add columns for deployments where pipeline_audit already exists as a demo table.
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS window_start_utc TIMESTAMPTZ;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS window_end_utc TIMESTAMPTZ;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS raw_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS clean_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS rejected_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS execution_duration_sec DOUBLE PRECISION;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS status TEXT;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ DEFAULT NOW();
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS finished_at TIMESTAMPTZ;
ALTER TABLE public.pipeline_audit ADD COLUMN IF NOT EXISTS error_message TEXT;

CREATE TABLE IF NOT EXISTS public.earthquakes_clean (
    id TEXT PRIMARY KEY,
    magnitude DOUBLE PRECISION NOT NULL CHECK (magnitude >= 0),
    place TEXT,
    event_time TIMESTAMPTZ NOT NULL,
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    depth_km DOUBLE PRECISION CHECK (depth_km IS NULL OR depth_km >= 0),
    magnitude_type TEXT,
    alert TEXT,
    tsunami SMALLINT NOT NULL DEFAULT 0 CHECK (tsunami IN (0, 1)),
    significance INTEGER,
    event_type TEXT,
    magnitude_category TEXT NOT NULL,
    depth_category TEXT NOT NULL,
    country TEXT,
    region TEXT,
    utc_date DATE NOT NULL,
    utc_hour SMALLINT NOT NULL CHECK (utc_hour BETWEEN 0 AND 23),
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    last_seen_run_id UUID REFERENCES public.pipeline_audit(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Additive migration columns for an existing earthquakes_clean demo table.
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS place TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS event_time TIMESTAMPTZ;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS longitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS latitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS depth_km DOUBLE PRECISION;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS magnitude_type TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS alert TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS tsunami SMALLINT DEFAULT 0;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS significance INTEGER;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS event_type TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS magnitude_category TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS depth_category TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS country TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS region TEXT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS utc_date DATE;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS utc_hour SMALLINT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS day_of_week SMALLINT;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS last_seen_run_id UUID;
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS ingested_at TIMESTAMPTZ DEFAULT NOW();
ALTER TABLE public.earthquakes_clean ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW();

-- Ensure a primary key on the stable USGS source event id. This will fail visibly
-- if legacy rows contain NULL/duplicate IDs; resolve those before continuing.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.earthquakes_clean'::regclass
          AND contype = 'p'
    ) THEN
        ALTER TABLE public.earthquakes_clean
            ADD CONSTRAINT earthquakes_clean_pkey PRIMARY KEY (id);
    END IF;
END $$;

-- Foreign key added conditionally for existing clean tables.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.earthquakes_clean'::regclass
          AND conname = 'earthquakes_clean_last_seen_run_id_fkey'
    ) THEN
        ALTER TABLE public.earthquakes_clean
            ADD CONSTRAINT earthquakes_clean_last_seen_run_id_fkey
            FOREIGN KEY (last_seen_run_id) REFERENCES public.pipeline_audit(run_id);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_earthquakes_clean_event_time ON public.earthquakes_clean(event_time);
CREATE INDEX IF NOT EXISTS idx_earthquakes_clean_magnitude_category ON public.earthquakes_clean(magnitude_category);
CREATE INDEX IF NOT EXISTS idx_earthquakes_clean_depth_category ON public.earthquakes_clean(depth_category);
CREATE INDEX IF NOT EXISTS idx_earthquakes_clean_country_region ON public.earthquakes_clean(country, region);

CREATE TABLE IF NOT EXISTS public.earthquakes_summary (
    magnitude_category TEXT PRIMARY KEY,
    total_events BIGINT NOT NULL,
    average_magnitude DOUBLE PRECISION,
    maximum_magnitude DOUBLE PRECISION,
    average_depth_km DOUBLE PRECISION,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.earthquakes_depth_summary (
    depth_category TEXT PRIMARY KEY,
    total_events BIGINT NOT NULL,
    average_magnitude DOUBLE PRECISION,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.earthquakes_time_summary (
    utc_date DATE NOT NULL,
    utc_hour SMALLINT NOT NULL CHECK (utc_hour BETWEEN 0 AND 23),
    total_events BIGINT NOT NULL,
    average_magnitude DOUBLE PRECISION,
    maximum_magnitude DOUBLE PRECISION,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (utc_date, utc_hour)
);

-- Summary Unknown is a documented grouping key for unresolved geography.
-- In earthquakes_clean, country/region remain NULL when they cannot be resolved.
CREATE TABLE IF NOT EXISTS public.earthquakes_geography_summary (
    country TEXT NOT NULL,
    region TEXT NOT NULL,
    total_events BIGINT NOT NULL,
    average_magnitude DOUBLE PRECISION,
    maximum_magnitude DOUBLE PRECISION,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (country, region)
);

CREATE TABLE IF NOT EXISTS public.earthquakes_quarantine (
    quarantine_id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES public.pipeline_audit(run_id),
    source_event_id TEXT,
    rejection_reasons TEXT[] NOT NULL,
    raw_payload JSONB,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_earthquakes_quarantine_run_id
    ON public.earthquakes_quarantine(run_id);
CREATE INDEX IF NOT EXISTS idx_pipeline_audit_started_at
    ON public.pipeline_audit(started_at DESC);

-- Suggested sanity checks after migration:
-- SELECT COUNT(*) FROM public.earthquakes_clean;
-- SELECT COUNT(*) FROM public.earthquakes_quarantine;
-- SELECT * FROM public.pipeline_audit ORDER BY started_at DESC LIMIT 5;

-- Additive migration fields for pre-existing analytics / monitoring demo tables.
ALTER TABLE public.earthquakes_summary ADD COLUMN IF NOT EXISTS total_events BIGINT;
ALTER TABLE public.earthquakes_summary ADD COLUMN IF NOT EXISTS average_magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_summary ADD COLUMN IF NOT EXISTS maximum_magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_summary ADD COLUMN IF NOT EXISTS average_depth_km DOUBLE PRECISION;
ALTER TABLE public.earthquakes_summary ADD COLUMN IF NOT EXISTS generated_at TIMESTAMPTZ DEFAULT NOW();

ALTER TABLE public.earthquakes_depth_summary ADD COLUMN IF NOT EXISTS total_events BIGINT;
ALTER TABLE public.earthquakes_depth_summary ADD COLUMN IF NOT EXISTS average_magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_depth_summary ADD COLUMN IF NOT EXISTS generated_at TIMESTAMPTZ DEFAULT NOW();

ALTER TABLE public.earthquakes_time_summary ADD COLUMN IF NOT EXISTS total_events BIGINT;
ALTER TABLE public.earthquakes_time_summary ADD COLUMN IF NOT EXISTS average_magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_time_summary ADD COLUMN IF NOT EXISTS maximum_magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_time_summary ADD COLUMN IF NOT EXISTS generated_at TIMESTAMPTZ DEFAULT NOW();

ALTER TABLE public.earthquakes_geography_summary ADD COLUMN IF NOT EXISTS country TEXT;
ALTER TABLE public.earthquakes_geography_summary ADD COLUMN IF NOT EXISTS region TEXT;
ALTER TABLE public.earthquakes_geography_summary ADD COLUMN IF NOT EXISTS total_events BIGINT;
ALTER TABLE public.earthquakes_geography_summary ADD COLUMN IF NOT EXISTS average_magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_geography_summary ADD COLUMN IF NOT EXISTS maximum_magnitude DOUBLE PRECISION;
ALTER TABLE public.earthquakes_geography_summary ADD COLUMN IF NOT EXISTS generated_at TIMESTAMPTZ DEFAULT NOW();

ALTER TABLE public.earthquakes_quarantine ADD COLUMN IF NOT EXISTS run_id UUID;
ALTER TABLE public.earthquakes_quarantine ADD COLUMN IF NOT EXISTS source_event_id TEXT;
ALTER TABLE public.earthquakes_quarantine ADD COLUMN IF NOT EXISTS rejection_reasons TEXT[];
ALTER TABLE public.earthquakes_quarantine ADD COLUMN IF NOT EXISTS raw_payload JSONB;
ALTER TABLE public.earthquakes_quarantine ADD COLUMN IF NOT EXISTS rejected_at TIMESTAMPTZ DEFAULT NOW();

-- Canonical primary keys for pre-existing summary/monitoring tables that do
-- not yet have a primary key. If legacy duplicates or NULLs exist, clean them
-- through a reviewed migration before retrying; do not drop any source data.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'public.earthquakes_summary'::regclass AND contype = 'p') THEN
        ALTER TABLE public.earthquakes_summary ADD CONSTRAINT earthquakes_summary_pkey PRIMARY KEY (magnitude_category);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'public.earthquakes_depth_summary'::regclass AND contype = 'p') THEN
        ALTER TABLE public.earthquakes_depth_summary ADD CONSTRAINT earthquakes_depth_summary_pkey PRIMARY KEY (depth_category);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'public.earthquakes_time_summary'::regclass AND contype = 'p') THEN
        ALTER TABLE public.earthquakes_time_summary ADD CONSTRAINT earthquakes_time_summary_pkey PRIMARY KEY (utc_date, utc_hour);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'public.earthquakes_geography_summary'::regclass AND contype = 'p') THEN
        ALTER TABLE public.earthquakes_geography_summary ADD CONSTRAINT earthquakes_geography_summary_pkey PRIMARY KEY (country, region);
    END IF;
END $$;

-- Ensure the quarantine identifier is generated for the canonical insert path.
ALTER TABLE public.earthquakes_quarantine
    ADD COLUMN IF NOT EXISTS quarantine_id BIGINT GENERATED BY DEFAULT AS IDENTITY;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'public.earthquakes_quarantine'::regclass AND contype = 'p') THEN
        ALTER TABLE public.earthquakes_quarantine ADD CONSTRAINT earthquakes_quarantine_pkey PRIMARY KEY (quarantine_id);
    END IF;
END $$;
