-- +goose Up
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.tariffs ADD COLUMN event_surcharge bigint NOT NULL DEFAULT 0 CHECK (event_surcharge >= 0);
RESET ROLE;

-- +goose Down
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.tariffs DROP COLUMN event_surcharge;
RESET ROLE;
