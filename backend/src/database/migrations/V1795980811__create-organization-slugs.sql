-- Every slug an organization has had in its Insights URL (/company/{slug}).
-- One canonical slug per organization; the others are aliases that redirect to it.
-- No foreign key: slugs of deleted organizations stay reserved and are never reused.
-- mergedFromOrganizationId and canonicalBeforeMerge record the latest merge that moved a row
-- to its current organization, so an unmerge can give the slugs back.
CREATE TABLE IF NOT EXISTS public."organizationSlugs" (
    "slug"                     TEXT PRIMARY KEY,
    "organizationId"           UUID NOT NULL,
    "isCanonical"              BOOLEAN NOT NULL DEFAULT TRUE,
    "mergedFromOrganizationId" UUID NULL,
    "canonicalBeforeMerge"     BOOLEAN NOT NULL DEFAULT FALSE,
    "createdAt"                TIMESTAMPTZ NOT NULL DEFAULT now(),
    "updatedAt"                TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Same shape the Tinybird slug pipe produces: lowercase words joined by single dashes,
    -- an optional --N suffix. The organization id fallback for empty names fits it too.
    CONSTRAINT "organizationSlugs_slug_check"
        CHECK ("slug" ~ '^[a-z0-9]+(-[a-z0-9]+)*(--[0-9]+)?$'),
    -- Only a row moved by a merge carries merge history, and such a row is always an alias.
    CONSTRAINT "organizationSlugs_merge_history_check"
        CHECK ("mergedFromOrganizationId" IS NOT NULL OR NOT "canonicalBeforeMerge"),
    CONSTRAINT "organizationSlugs_merged_alias_check"
        CHECK ("mergedFromOrganizationId" IS NULL OR NOT "isCanonical")
);

CREATE UNIQUE INDEX IF NOT EXISTS "ix_organizationSlugs_canonical"
    ON public."organizationSlugs" ("organizationId")
    WHERE "isCanonical";

CREATE INDEX IF NOT EXISTS "ix_organizationSlugs_organizationId"
    ON public."organizationSlugs" ("organizationId");

CREATE INDEX IF NOT EXISTS "ix_organizationSlugs_mergedFromOrganizationId"
    ON public."organizationSlugs" ("mergedFromOrganizationId")
    WHERE "mergedFromOrganizationId" IS NOT NULL;
