-- Every Tinybird import job scarf-lfx-import started, until an attempt saw it end. Retries of one
-- run share a claim, so a late attempt can start a job after a newer one; each needs a wait.
CREATE TABLE IF NOT EXISTS scarf_lfx_import_jobs (
    job_id      TEXT PRIMARY KEY,
    day         DATE NOT NULL,
    table_name  TEXT NOT NULL,
    export_id   TEXT NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at    TIMESTAMPTZ,
    FOREIGN KEY (day, table_name, export_id)
        REFERENCES scarf_lfx_import_ledger (day, table_name, export_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS scarf_lfx_import_jobs_running_idx
    ON scarf_lfx_import_jobs (day, table_name)
    WHERE ended_at IS NULL;
