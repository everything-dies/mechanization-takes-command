-- +goose Up
SET LOCAL ROLE service_contracts_owner;
SELECT public.guard_columns('public.price_pilots', ARRAY['starts_at', 'ends_at']);
RESET ROLE;

-- +goose Down
SET LOCAL ROLE service_contracts_owner;
DROP TRIGGER guard_columns ON public.price_pilots;
RESET ROLE;
