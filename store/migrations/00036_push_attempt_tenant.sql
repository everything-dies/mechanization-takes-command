-- +goose Up
SET LOCAL ROLE service_contracts_owner;
ALTER TABLE public.push_attempts ADD COLUMN tenant text NOT NULL DEFAULT '';
ALTER TABLE public.push_attempts DROP CONSTRAINT push_attempts_pkey;
ALTER TABLE public.push_attempts ADD PRIMARY KEY (tenant, topic, message_id);

ALTER TABLE public.push_attempts ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.push_attempts FORCE ROW LEVEL SECURITY;

-- +goose StatementBegin
CREATE FUNCTION public.push_attempt_tenant() RETURNS text
LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
    SELECT CASE current_setting('app.tenant', true)
        WHEN E'\x1fregional' THEN ''
        ELSE NULLIF(NULLIF(current_setting('app.tenant', true), ''), '*')
    END
$$;
-- +goose StatementEnd

CREATE POLICY tenant_scope ON public.push_attempts FOR SELECT
    USING (tenant = public.push_attempt_tenant() OR current_setting('app.tenant', true) = '*'
        OR current_user = 'service_contracts_owner');
CREATE POLICY tenant_insert ON public.push_attempts FOR INSERT
    WITH CHECK (tenant = public.push_attempt_tenant());
CREATE POLICY tenant_update ON public.push_attempts FOR UPDATE
    USING (tenant = public.push_attempt_tenant())
    WITH CHECK (tenant = public.push_attempt_tenant());
CREATE POLICY tenant_delete ON public.push_attempts FOR DELETE
    USING (tenant = public.push_attempt_tenant() OR (
        current_user = 'service_contracts_owner' AND updated_at < statement_timestamp() - interval '7 days'
    ));

-- +goose StatementBegin
CREATE FUNCTION public.prune_push_attempts() RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DELETE FROM public.push_attempts WHERE updated_at < statement_timestamp() - interval '7 days'
$$;
-- +goose StatementEnd
REVOKE ALL ON FUNCTION public.prune_push_attempts() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.prune_push_attempts() TO service_contracts_app;
RESET ROLE;

-- +goose Down
SET LOCAL ROLE service_contracts_owner;
DROP FUNCTION public.prune_push_attempts();
DROP POLICY tenant_delete ON public.push_attempts;
DROP POLICY tenant_update ON public.push_attempts;
DROP POLICY tenant_insert ON public.push_attempts;
DROP POLICY tenant_scope ON public.push_attempts;
DROP FUNCTION public.push_attempt_tenant();
ALTER TABLE public.push_attempts NO FORCE ROW LEVEL SECURITY;
ALTER TABLE public.push_attempts DISABLE ROW LEVEL SECURITY;
ALTER TABLE public.push_attempts DROP CONSTRAINT push_attempts_pkey;
DELETE FROM public.push_attempts AS lesser USING public.push_attempts AS greater
WHERE lesser.topic = greater.topic AND lesser.message_id = greater.message_id
  AND (lesser.failures, lesser.updated_at, lesser.tenant) < (greater.failures, greater.updated_at, greater.tenant);
ALTER TABLE public.push_attempts DROP COLUMN tenant;
ALTER TABLE public.push_attempts ADD PRIMARY KEY (topic, message_id);
RESET ROLE;
