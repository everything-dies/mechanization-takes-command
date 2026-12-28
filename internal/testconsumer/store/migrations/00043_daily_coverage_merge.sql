-- +goose Up
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.daily_coverage
    DROP CONSTRAINT daily_coverage_tenant_facility_id_day_key,
    ADD CONSTRAINT daily_coverage_tenant_facility_id_day_key UNIQUE (tenant, facility_id, day) DEFERRABLE INITIALLY IMMEDIATE;
RESET ROLE;

-- +goose Down
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.daily_coverage
    DROP CONSTRAINT daily_coverage_tenant_facility_id_day_key,
    ADD CONSTRAINT daily_coverage_tenant_facility_id_day_key UNIQUE (tenant, facility_id, day);
RESET ROLE;
