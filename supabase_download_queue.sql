-- Run this in the Supabase SQL Editor to persist active downloads and the shared download queue across admins and restarts.
CREATE TABLE IF NOT EXISTS public.download_queue (
    task_id TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'scanning', 'running')),
    position INTEGER NOT NULL DEFAULT 0,
    user_id BIGINT NOT NULL,
    admin_label TEXT NOT NULL,
    chat_id BIGINT,
    url TEXT NOT NULL,
    page_range TEXT,
    dest_id BIGINT NOT NULL DEFAULT 0,
    dest_name TEXT,
    topic_id BIGINT,
    topic_title TEXT,
    selected_videos JSONB,
    current_file TEXT,
    progress_pct DOUBLE PRECISION NOT NULL DEFAULT 0,
    total_items INTEGER NOT NULL DEFAULT 0,
    done_items INTEGER NOT NULL DEFAULT 0,
    left_items INTEGER NOT NULL DEFAULT 0,
    active_downloads JSONB NOT NULL DEFAULT '{}'::jsonb,
    active_uploads JSONB NOT NULL DEFAULT '{}'::jsonb,
    pending_items JSONB NOT NULL DEFAULT '[]'::jsonb,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS download_queue_status_position_idx
    ON public.download_queue (status, position, queued_at);

GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.download_queue TO anon, authenticated, service_role;

ALTER TABLE public.download_queue ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'download_queue'
          AND policyname = 'Allow bot access to download_queue'
    ) THEN
        CREATE POLICY "Allow bot access to download_queue"
            ON public.download_queue
            FOR ALL
            TO anon, authenticated
            USING (true)
            WITH CHECK (true);
    END IF;
END $$;
