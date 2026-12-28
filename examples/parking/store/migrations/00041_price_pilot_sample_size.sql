-- +goose Up
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.price_pilots ADD COLUMN sample_size integer CHECK (sample_size IS NULL OR sample_size > 0);
RESET ROLE;

-- +goose Down
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.price_pilots DROP COLUMN sample_size;
RESET ROLE;
