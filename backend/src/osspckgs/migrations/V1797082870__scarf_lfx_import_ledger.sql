-- One row per export run of the Scarf LFX aggregates, tracked by scarf-lfx-import
-- (services/apps/packages_worker/src/scarf-lfx). Rows are kept, so a run is imported only once.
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
    retry_at                  TIMESTAMPTZ,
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
);

CREATE INDEX IF NOT EXISTS scarf_lfx_import_ledger_importable_idx
    ON scarf_lfx_import_ledger (status, day)
    WHERE status IN ('pending', 'claimed', 'importing');
