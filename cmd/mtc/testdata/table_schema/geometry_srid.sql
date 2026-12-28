CREATE TABLE public.tariffs (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    status geometry(MultiPolygon, 3857) NOT NULL,
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.tariffs');
CREATE INDEX tariffs_status ON public.tariffs USING gist (status);
