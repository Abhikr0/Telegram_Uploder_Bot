-- Run this in the Supabase SQL Editor to allow bot uploads to insert into public.media with the anon key.
GRANT SELECT, INSERT ON TABLE public.media TO anon, authenticated, service_role;

ALTER TABLE public.media ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS "Allow bot insert to media" ON public.media;
CREATE POLICY "Allow bot insert to media"
    ON public.media
    FOR INSERT
    TO anon, authenticated
    WITH CHECK (true);
