-- No foreign key on purpose: slugs of deleted or merged organizations stay reserved.
CREATE TABLE IF NOT EXISTS public."organizationSlugs" (
    "slug"                     TEXT PRIMARY KEY,
    "organizationId"           UUID NOT NULL,
    "isCanonical"              BOOLEAN NOT NULL DEFAULT TRUE,
    "mergedFromOrganizationId" UUID NULL,
    "canonicalBeforeMerge"     BOOLEAN NOT NULL DEFAULT FALSE,
    "createdAt"                TIMESTAMPTZ NOT NULL DEFAULT now(),
    "updatedAt"                TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Same shape as the Tinybird slug pipe: base or base--N (the org-id fallback fits too).
    CONSTRAINT "organizationSlugs_slug_check"
        CHECK ("slug" ~ '^[a-z0-9]+(-[a-z0-9]+)*(--[0-9]+)?$'),
    -- Merge history is set only on alias rows a merge moved, so an unmerge can give them back.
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
