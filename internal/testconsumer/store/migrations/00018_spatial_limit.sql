-- +goose Up
SET LOCAL ROLE service_contracts_owner;
SET LOCAL app.tenant = '*';

CREATE TABLE public.service_settings (
    id text PRIMARY KEY,
    version bigint NOT NULL DEFAULT 1,
    value integer NOT NULL CHECK (value > 0)
);
INSERT INTO public.service_settings (id, value) VALUES ('zones_per_city_limit', 500);
GRANT SELECT ON public.service_settings TO service_contracts_app;

CREATE TABLE public.zone_counts (
    id text PRIMARY KEY, version bigint NOT NULL DEFAULT 1, zone_count integer NOT NULL CHECK (zone_count >= 0)
);

-- +goose StatementBegin
CREATE FUNCTION public.enforce_zone_limit() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    IF TG_OP = 'DELETE' OR TG_OP = 'UPDATE' THEN
        UPDATE public.zone_counts SET zone_count = zone_count - 1 WHERE id = OLD.tenant;
    END IF;
    IF TG_OP = 'INSERT' OR TG_OP = 'UPDATE' THEN
        INSERT INTO public.zone_counts (id, zone_count) VALUES (NEW.tenant, 1)
        ON CONFLICT (id) DO UPDATE SET zone_count = zone_counts.zone_count + 1
        WHERE zone_counts.zone_count < (SELECT value FROM public.service_settings WHERE id = 'zones_per_city_limit');
        IF NOT FOUND THEN
            RAISE EXCEPTION 'zone limit exceeded' USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER zones_city_limit AFTER INSERT OR DELETE OR UPDATE OF tenant ON public.zones
FOR EACH ROW EXECUTE FUNCTION public.enforce_zone_limit();
REVOKE ALL ON FUNCTION public.enforce_zone_limit() FROM PUBLIC;
REVOKE ALL ON public.zone_counts FROM PUBLIC, service_contracts_app;
RESET ROLE;

-- +goose Down
DROP TRIGGER zones_city_limit ON public.zones;
DROP FUNCTION public.enforce_zone_limit();
DROP TABLE public.zone_counts;
DROP TABLE public.service_settings;
