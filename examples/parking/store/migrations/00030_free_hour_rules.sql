-- +goose Up
SET LOCAL ROLE service_contracts_owner;

CREATE TABLE public.free_hour_rules (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    minutes bigint NOT NULL CHECK (minutes >= 0),
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.free_hour_rules');

RESET ROLE;

-- +goose Down
DROP TABLE public.free_hour_rules;
