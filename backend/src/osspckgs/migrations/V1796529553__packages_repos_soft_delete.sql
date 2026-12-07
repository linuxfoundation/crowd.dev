-- Soft delete for packages, repos and package_repos (linuxfoundation/lfx-cdp-insights-ops#1282).
-- Nullable, no default: metadata-only ALTERs. lock_timeout fails fast behind long worker writes.
SET LOCAL lock_timeout = '5s';

ALTER TABLE packages      ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
ALTER TABLE repos         ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
ALTER TABLE package_repos ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;

-- Readers use the *_live views; writes stay on the tables. SELECT * is expanded at creation:
-- a migration that adds a column to one of these tables must recreate its view.
CREATE OR REPLACE VIEW packages_live AS
    SELECT * FROM packages WHERE deleted_at IS NULL;
CREATE OR REPLACE VIEW repos_live AS
    SELECT * FROM repos WHERE deleted_at IS NULL;
-- A link is live only when it, its package and its repo are all live.
CREATE OR REPLACE VIEW package_repos_live AS
    SELECT pr.*
      FROM package_repos pr
     WHERE pr.deleted_at IS NULL
       AND EXISTS (SELECT 1 FROM packages p WHERE p.id = pr.package_id AND p.deleted_at IS NULL)
       AND EXISTS (SELECT 1 FROM repos r WHERE r.id = pr.repo_id AND r.deleted_at IS NULL);
