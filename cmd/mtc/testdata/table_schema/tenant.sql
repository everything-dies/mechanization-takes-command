CREATE TABLE public.tariffs (
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    status text NOT NULL,
    PRIMARY KEY (id)
);
SELECT public.tenant_table('public.tariffs');
