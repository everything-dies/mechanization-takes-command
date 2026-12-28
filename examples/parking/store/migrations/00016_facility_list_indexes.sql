-- +goose Up
SET LOCAL ROLE service_contracts_owner;
CREATE INDEX facilities_name_page ON public.facilities (tenant, name, id);
CREATE INDEX facilities_newest_page ON public.facilities (tenant, updated_at, id);
RESET ROLE;

-- +goose Down
SET LOCAL ROLE service_contracts_owner;
DROP INDEX public.facilities_newest_page;
DROP INDEX public.facilities_name_page;
RESET ROLE;
