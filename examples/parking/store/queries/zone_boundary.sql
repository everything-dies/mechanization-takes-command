-- name: ZoneBoundary :one
SELECT boundary FROM public.zones WHERE tenant = $1 AND id = $2;
