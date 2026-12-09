-- Soft delete for packages, repos and package_repos (linuxfoundation/lfx-cdp-insights-ops#1282).
-- Nullable, no default: metadata-only ALTERs. lock_timeout fails fast behind long worker writes.
SET LOCAL lock_timeout = '5s';

ALTER TABLE packages      ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
ALTER TABLE repos         ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
ALTER TABLE package_repos ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
