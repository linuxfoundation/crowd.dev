DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname = 'sequin_pub'
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_publication_tables
        WHERE pubname = 'sequin_pub'
          AND schemaname = 'public'
          AND tablename = 'repo_docker'
    ) THEN
        ALTER PUBLICATION sequin_pub ADD TABLE repo_docker;
    END IF;
END$$;

ALTER TABLE public.repo_docker REPLICA IDENTITY FULL;
