-- A global name index let a name clash reveal other users' private collections.
DROP INDEX IF EXISTS unique_collection_name;

CREATE UNIQUE INDEX IF NOT EXISTS unique_collection_name_curated
    ON public.collections (name)
    WHERE "deletedAt" IS NULL AND "ssoUserId" IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS unique_collection_name_per_owner
    ON public.collections ("ssoUserId", name)
    WHERE "deletedAt" IS NULL AND "ssoUserId" IS NOT NULL;
