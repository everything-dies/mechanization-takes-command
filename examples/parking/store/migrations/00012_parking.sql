-- +goose Up
SET LOCAL ROLE service_contracts_owner;

-- Tariff is a city's parking price schedule.
CREATE TABLE public.tariffs (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    name text NOT NULL,
    status text NOT NULL CHECK (status IN ('draft', 'active', 'retired')),
    daily_cap bigint CHECK (daily_cap >= 0),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.tariffs');

-- RateBand prices an interval of a tariff's day.
CREATE TABLE public.rate_bands (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    tariff_id text NOT NULL,
    starts_at time NOT NULL,
    ends_at time NOT NULL,
    hourly bigint NOT NULL CHECK (hourly >= 0),
    PRIMARY KEY (tenant, id),
    FOREIGN KEY (tenant, tariff_id) REFERENCES public.tariffs (tenant, id) ON DELETE CASCADE
);
SELECT public.tenant_table('public.rate_bands');

-- Zone is a named parking area.
CREATE TABLE public.zones (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    name text NOT NULL,
    boundary geometry(MultiPolygon, 4326) NOT NULL CHECK (ST_IsValid(boundary)),
    PRIMARY KEY (tenant, id)
);
CREATE INDEX zones_boundary ON public.zones USING gist (boundary);
SELECT public.tenant_table('public.zones');

-- Facility is a curb block or garage within a parking zone.
CREATE TABLE public.facilities (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    zone_id text NOT NULL,
    name text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('curb', 'garage')),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant, id),
    FOREIGN KEY (tenant, zone_id) REFERENCES public.zones (tenant, id)
);
SELECT public.tenant_table('public.facilities');

-- AssignmentRule assigns a tariff to a facility in priority order.
CREATE TABLE public.assignment_rules (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    facility_id text NOT NULL,
    tariff_id text NOT NULL,
    position bigint NOT NULL CHECK (position > 0),
    PRIMARY KEY (tenant, id),
    FOREIGN KEY (tenant, facility_id) REFERENCES public.facilities (tenant, id),
    FOREIGN KEY (tenant, tariff_id) REFERENCES public.tariffs (tenant, id),
    CONSTRAINT assignment_rules_position UNIQUE (tenant, position) DEFERRABLE INITIALLY DEFERRED
);
SELECT public.tenant_table('public.assignment_rules');

-- DailyCoverage records the tariff covering a facility on a given day.
CREATE TABLE public.daily_coverage (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    facility_id text NOT NULL,
    tariff_id text NOT NULL,
    day date NOT NULL,
    PRIMARY KEY (tenant, id),
    FOREIGN KEY (tenant, facility_id) REFERENCES public.facilities (tenant, id),
    FOREIGN KEY (tenant, tariff_id) REFERENCES public.tariffs (tenant, id),
    UNIQUE (tenant, facility_id, day)
);
SELECT public.tenant_table('public.daily_coverage');
RESET ROLE;

-- +goose Down
DROP TABLE public.daily_coverage;
DROP TABLE public.assignment_rules;
DROP TABLE public.facilities;
DROP TABLE public.zones;
DROP TABLE public.rate_bands;
DROP TABLE public.tariffs;
