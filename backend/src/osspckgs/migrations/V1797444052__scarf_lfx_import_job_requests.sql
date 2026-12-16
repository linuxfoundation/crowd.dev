-- A job row is written before its request to Tinybird is sent, so a job whose response was lost is
-- still waited for. started_at is when the request may be sent; requests are spaced by it.
ALTER TABLE scarf_lfx_import_jobs DROP CONSTRAINT IF EXISTS scarf_lfx_import_jobs_pkey;
ALTER TABLE scarf_lfx_import_jobs ADD COLUMN IF NOT EXISTS id BIGINT GENERATED ALWAYS AS IDENTITY;
ALTER TABLE scarf_lfx_import_jobs ADD PRIMARY KEY (id);
ALTER TABLE scarf_lfx_import_jobs ALTER COLUMN job_id DROP NOT NULL;
ALTER TABLE scarf_lfx_import_jobs ADD COLUMN IF NOT EXISTS datasource TEXT;

CREATE INDEX IF NOT EXISTS scarf_lfx_import_jobs_job_id_idx
    ON scarf_lfx_import_jobs (job_id);

CREATE INDEX IF NOT EXISTS scarf_lfx_import_jobs_started_at_idx
    ON scarf_lfx_import_jobs (started_at);
