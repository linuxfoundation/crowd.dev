-- NULL marks a mapping whose keyword history still has to be queued for backfill on its
-- workspace's mention poll. Active mappings were already ingested, so they start as queued;
-- deactivated ones stay NULL, so a reactivation by a not yet upgraded worker still gets queued.
ALTER TABLE integration."octolensKeywordMappings"
    ADD COLUMN IF NOT EXISTS "backfillQueuedAt" TIMESTAMPTZ NULL;

UPDATE integration."octolensKeywordMappings"
SET "backfillQueuedAt" = now()
WHERE "backfillQueuedAt" IS NULL
  AND "deactivatedAt" IS NULL;
