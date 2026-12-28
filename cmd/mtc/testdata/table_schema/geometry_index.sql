CREATE TABLE public.tariffs (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    status geometry(MultiPolygon, 4326) NOT NULL,
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.tariffs');
