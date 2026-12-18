-- Scarf adds three tables to the LFX aggregates export: company_snapshot (the companies Scarf
-- changed since its last snapshot), funnel_stages and package_owners (daily snapshots).
ALTER TABLE scarf_lfx_import_ledger
    DROP CONSTRAINT IF EXISTS scarf_lfx_import_ledger_table_name_check;
ALTER TABLE scarf_lfx_import_ledger
    ADD CONSTRAINT scarf_lfx_import_ledger_table_name_check CHECK (table_name IN (
        'totals', 'versions', 'countries', 'companies', 'downloaders', 'company_attributes',
        'company_snapshot', 'funnel_stages', 'package_owners'));
