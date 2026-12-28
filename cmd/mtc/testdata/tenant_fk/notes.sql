-- name: NoteCity :one
SELECT t.name FROM public.notes n JOIN public.tenants t ON t.id = n.tenant WHERE n.id = $1;
