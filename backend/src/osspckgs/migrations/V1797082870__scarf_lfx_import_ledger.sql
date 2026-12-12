-- scarf-lfx-import
--
-- One row per (day, table, export run) of the Scarf LFX aggregates export, tracked by the
-- scarf-lfx-import Temporal workflows (services/apps/packages_worker/src/scarf-lfx).
--
-- Partitioned daily via pg_partman (extension + schema already created in
-- V1780231200__npm_worker.sql). Days before the first partition land in the default partition.
CREATE TABLE IF NOT EXISTS scarf_lfx_import_ledger (
    day                       DATE NOT NULL,
    table_name                TEXT NOT NULL CHECK (table_name IN (
                                  'totals', 'versions', 'countries', 'companies',
                                  'downloaders', 'company_attributes')),
    export_id                 TEXT NOT NULL,
    status                    TEXT NOT NULL DEFAULT 'pending' CHECK (status IN (
                                  'pending', 'claimed', 'importing', 'done',
                                  'superseded', 'failed')),
    data_uri                  TEXT NOT NULL,
    success_uri               TEXT NOT NULL,
    rows                      BIGINT NOT NULL,
    downloads_count           BIGINT,
    packages                  BIGINT,
    format                    TEXT NOT NULL,
    source                    TEXT,
    job                       TEXT,
    export_duration_ms        BIGINT,
    exported_at               TIMESTAMPTZ NOT NULL,
    attempts                  INTEGER NOT NULL DEFAULT 0,
    processing_started_at     TIMESTAMPTZ,
    tinybird_datasource       TEXT,
    tinybird_job_id           TEXT,
    imported_rows             BIGINT,
    imported_downloads_count  BIGINT,
    superseded_by             TEXT,
    error                     JSONB,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at              TIMESTAMPTZ,
    PRIMARY KEY (day, table_name, export_id)
)
PARTITION BY RANGE (day);

CREATE INDEX IF NOT EXISTS scarf_lfx_import_ledger_importable_idx
    ON scarf_lfx_import_ledger (status, day)
    WHERE status IN ('pending', 'claimed', 'importing');

-- Retention must stay longer than SCARF_LFX_LOOKBACK_DAYS, or discovery re-imports dropped days.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM partman.part_config
    WHERE parent_table = 'public.scarf_lfx_import_ledger'
  ) THEN
    PERFORM partman.create_parent(
      p_parent_table    => 'public.scarf_lfx_import_ledger',
      p_control         => 'day',
      p_interval        => '1 day',
      p_premake         => 7,
      p_start_partition => (CURRENT_DATE - 30)::text
    );
  END IF;

  UPDATE partman.part_config
     SET retention = '90 days',
         retention_keep_table = false
   WHERE parent_table = 'public.scarf_lfx_import_ledger';
END
$$;
