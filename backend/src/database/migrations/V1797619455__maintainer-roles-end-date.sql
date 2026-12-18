DROP MATERIALIZED VIEW IF EXISTS mv_maintainer_roles;

CREATE MATERIALIZED VIEW mv_maintainer_roles AS
SELECT
    mai.id,
    mei."memberId",
    r."segmentId",
    mai."createdAt" AS "dateStart",
    -- endDate is stored as naive UTC; convert it so it matches dateStart's timestamptz
    mai."endDate" AT TIME ZONE 'UTC' AS "dateEnd",
    r.url,
    CASE WHEN i.platform = 'github-nango' THEN 'github' ELSE i.platform END AS "repoType",
    mai.role
FROM "maintainersInternal" mai
JOIN "memberIdentities" mei ON mai."identityId" = mei.id
JOIN public.repositories r ON mai."repoId" = r.id
JOIN integrations i ON r."sourceIntegrationId" = i.id
WHERE r."deletedAt" IS NULL;

-- REFRESH MATERIALIZED VIEW CONCURRENTLY (refresh-mvs cron job) requires this unique index
CREATE UNIQUE INDEX mv_maintainer_roles_id ON mv_maintainer_roles (id);

CREATE INDEX "ix_mv_maintainer_roles_memberId" ON mv_maintainer_roles ("memberId");
