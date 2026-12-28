-- +goose Up
SET LOCAL ROLE service_contracts_owner;

CREATE TABLE public.price_pilots (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL,
    status text NOT NULL CHECK (status IN ('scheduled', 'active', 'ended', 'cancelled')),
    CHECK (ends_at > starts_at),
    PRIMARY KEY (tenant, id)
);
CREATE INDEX price_pilots_sweep ON public.price_pilots (tenant, status, starts_at, ends_at, id);
SELECT public.tenant_table('public.price_pilots');

CREATE TABLE public.driver_groups (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    revision text NOT NULL,
    name text NOT NULL,
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.driver_groups');

RESET ROLE;

-- +goose Down
DROP TABLE public.driver_groups;
DROP TABLE public.price_pilots;
