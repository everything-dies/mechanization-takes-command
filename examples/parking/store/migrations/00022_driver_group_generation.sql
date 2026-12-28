-- +goose Up
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.driver_groups ADD COLUMN generation text NOT NULL DEFAULT gen_random_uuid()::text;
RESET ROLE;

-- +goose Down
ALTER TABLE public.driver_groups DROP COLUMN generation;
