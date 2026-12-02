-- NULL marks a mapping whose keyword history still has to be queued for backfill on its
-- workspace's mention poll. Existing mappings were already ingested, so they start as queued.
ALTER TABLE integration."octolensKeywordMappings"
    ADD COLUMN IF NOT EXISTS "backfillQueuedAt" TIMESTAMPTZ NULL;

UPDATE integration."octolensKeywordMappings"
SET "backfillQueuedAt" = now()
WHERE "backfillQueuedAt" IS NULL;
