-- Run this in the Supabase SQL Editor to store Telegram forum topics in PostgreSQL.
CREATE TABLE IF NOT EXISTS public.forum_topics (
    chat_id BIGINT NOT NULL,
    topic_id BIGINT NOT NULL,
    title TEXT NOT NULL,
    closed BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chat_id, topic_id)
);

GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.forum_topics TO anon, authenticated, service_role;

ALTER TABLE public.forum_topics ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS "Allow bot access to forum_topics" ON public.forum_topics;
CREATE POLICY "Allow bot access to forum_topics"
    ON public.forum_topics
    FOR ALL
    TO anon, authenticated
    USING (true)
    WITH CHECK (true);
