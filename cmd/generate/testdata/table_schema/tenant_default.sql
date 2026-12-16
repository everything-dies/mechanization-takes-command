CREATE TABLE public.tariffs (
    tenant text NOT NULL,
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    status text NOT NULL,
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.tariffs');
