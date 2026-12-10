-- The Temporal run that last claimed the unit; run-end writes only apply while it still matches.
ALTER TABLE integration.sync_units
    ADD COLUMN IF NOT EXISTS "claimRunId" TEXT NULL;
