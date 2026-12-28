-- name: NoteBody :one
SELECT body FROM public.notes WHERE id = $1;
