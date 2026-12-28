-- +goose Up
SET LOCAL ROLE service_contracts_owner;

CREATE TABLE public.facility_occupancies (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    facility text NOT NULL,
    hour timestamptz NOT NULL,
    occupied bigint NOT NULL CHECK (occupied >= 0),
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.facility_occupancies');

RESET ROLE;

-- +goose Down
SET LOCAL ROLE service_contracts_owner;
DROP TABLE public.facility_occupancies;
RESET ROLE;
