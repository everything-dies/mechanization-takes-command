-- +goose Up
SET LOCAL ROLE service_contracts_owner;
SET LOCAL app.tenant = '*';

-- Spatial queries scan at most this many zones for one city under forced RLS.
CREATE TABLE public.service_settings (
    id text PRIMARY KEY,
    version bigint NOT NULL DEFAULT 1,
    value integer NOT NULL CHECK (value > 0)
);
INSERT INTO public.service_settings (id, value) VALUES ('zones_per_city_limit', 500);
GRANT SELECT ON public.service_settings TO service_contracts_app;

LOCK TABLE public.zones IN SHARE ROW EXCLUSIVE MODE;

-- +goose StatementBegin
DO $$
DECLARE
    over_limit text;
BEGIN
    SELECT string_agg(tenant, ', ' ORDER BY tenant) INTO over_limit
    FROM (
        SELECT tenant FROM public.zones GROUP BY tenant
        HAVING count(*) > (SELECT value FROM public.service_settings WHERE id = 'zones_per_city_limit')
    ) AS cities;
    IF over_limit IS NOT NULL THEN
        RAISE EXCEPTION 'cities already exceed zones_per_city_limit: %', over_limit;
    END IF;
END;
$$;
-- +goose StatementEnd

CREATE TABLE public.zone_counts (
    id text PRIMARY KEY,
    version bigint NOT NULL DEFAULT 1,
    zone_count integer NOT NULL CHECK (zone_count >= 0)
);
INSERT INTO public.zone_counts (id, zone_count)
SELECT tenant, count(*)::integer FROM public.zones GROUP BY tenant;

-- +goose StatementBegin
CREATE FUNCTION public.enforce_zone_limit() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
DECLARE
    row_limit integer;
BEGIN
    IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND NEW.tenant <> OLD.tenant) THEN
        UPDATE public.zone_counts SET zone_count = zone_count - 1 WHERE id = OLD.tenant;
    END IF;
    IF TG_OP = 'INSERT' OR (TG_OP = 'UPDATE' AND NEW.tenant <> OLD.tenant) THEN
        INSERT INTO public.zone_counts (id, zone_count) VALUES (NEW.tenant, 0) ON CONFLICT DO NOTHING;
        SELECT value INTO row_limit FROM public.service_settings WHERE id = 'zones_per_city_limit';
        IF row_limit IS NULL THEN
            RAISE EXCEPTION 'zones_per_city_limit is not configured' USING ERRCODE = '23514';
        END IF;
        UPDATE public.zone_counts SET zone_count = zone_count + 1
        WHERE id = NEW.tenant AND zone_count < row_limit;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'city zone limit exceeded' USING ERRCODE = '23514';
        END IF;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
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
