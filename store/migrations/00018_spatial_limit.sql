-- +goose Up
SET LOCAL ROLE service_contracts_owner;

-- Spatial queries scan at most this many zones for one city under forced RLS.
CREATE TABLE public.service_settings (
    id text PRIMARY KEY,
    version bigint NOT NULL DEFAULT 1,
    value integer NOT NULL CHECK (value > 0)
);
INSERT INTO public.service_settings (id, value) VALUES ('zones_per_city_limit', 500);
GRANT SELECT ON public.service_settings TO service_contracts_app;

-- +goose StatementBegin
CREATE FUNCTION public.enforce_zone_limit() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    row_limit integer;
    row_count integer;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(NEW.tenant, 0));
    SELECT value INTO row_limit FROM public.service_settings WHERE id = 'zones_per_city_limit';
    IF row_limit IS NULL THEN
        RAISE EXCEPTION 'zones_per_city_limit is not configured' USING ERRCODE = '23514';
    END IF;
    SELECT count(*) INTO row_count FROM public.zones WHERE tenant = NEW.tenant AND (TG_OP <> 'UPDATE' OR id <> OLD.id);
    IF row_count >= row_limit THEN
        RAISE EXCEPTION 'city zone limit exceeded' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER zones_city_limit BEFORE INSERT OR UPDATE OF tenant ON public.zones
FOR EACH ROW EXECUTE FUNCTION public.enforce_zone_limit();
REVOKE ALL ON FUNCTION public.enforce_zone_limit() FROM PUBLIC;
RESET ROLE;

-- +goose Down
DROP TRIGGER zones_city_limit ON public.zones;
DROP FUNCTION public.enforce_zone_limit();
DROP TABLE public.service_settings;
