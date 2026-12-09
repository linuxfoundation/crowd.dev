# ADR-0041: Soft delete for packages, repos and package_repos

**Date**: 2026-12-09
**Status**: proposed
**Deciders**: Justin Woo, Joana Maia

## Context

Tinybird keeps only `$.record.*` from Sequin events in ReplacingMergeTree datasources, so a hard `DELETE` in packages-db never reaches it and the last live version of the row stays there. By 2026-12 this had left 92,581 `packageRepos` links on 45,044 mixed-case GitHub repos that `V1784718693` merged away in Postgres. The duplicate-package work also needs a way to mark packages and repos as deleted without losing them (linuxfoundation/lfx-cdp-insights-ops#1282).

## Decision

We add a nullable `deleted_at` to `packages`, `repos` and `package_repos`, replicated to Tinybird as `deletedAt`, and make `package_repos` removals soft. Readers filter `deleted_at IS NULL` inline, the same way `security_contacts` and `advisory_affected_ranges` do. Deleting a package or repo soft-deletes its links in the same transaction, so a link only ever checks its own `deleted_at`.

## Details

- `V1796529553` adds the columns: nullable with no default, a metadata-only `ALTER` that rewrites no rows and sends nothing through Sequin.
- `removeDeclaredPackageRepo` and `deleteMavenPackageRepoLinks` set `deleted_at` through `softDeletePackageReposSql`; the cargo prune does the same update inline. No writer may `DELETE` from `package_repos`.
- Every soft delete moves the datasource's version column. For `package_repos` that is `GREATEST(clock_timestamp(), verified_at + 1 ms)` (`nextPackageRepoVersion`): a delete and a revive in one transaction would otherwise share `NOW()`, and Tinybird could keep either.
- The `(package_id, repo_id)` key stays. A re-declared link hits `ON CONFLICT` on the dead row, and `KEEP_HIGHEST_CONFLICT_UPDATE` takes the new claim wholesale and clears `deleted_at`.
- Only live links count as competing GitHub repos (`competingGithubRepoExpr`, and `rescore_package_repo_confidence` from `V1796529554`), so removing a GitHub link lifts the penalty on the package's other links. Rescores skip dead links.
- Tinybird readers of `packageRepos` read `FINAL` and filter `isNull(deletedAt)` inline. `FINAL` keeps a deleted link's older live version from matching.
- Nothing deletes `packages` or `repos` yet, and their readers do not filter `deleted_at`. The change that first deletes them adds those filters and soft-deletes the affected links in the same transaction, bumping each table's version column (`last_synced_at` for `packages`, `updated_at` for `repos`). Upserts leave `deleted_at` alone, so re-ingest does not revive a deleted package or repo.
- Rows already orphaned in Tinybird have no Postgres row left to emit a delete. Adding the column does not remove them; a separate, scheduled rebuild of `packageRepos` and `repos` with a Sequin backfill does.

## Alternatives Considered

### Alternative 1: Live views and pipes

- **Pros**: one place defines "live"; readers of `packages` and `repos` would skip deleted rows before anything deletes them.
- **Cons**: `SELECT *` views fix their column list at creation, so every migration that adds a column must recreate the view. Reading through a view loses primary-key `GROUP BY` inference, which broke the security-contacts batch query while this was tried. No other soft-deleted table in the repo uses views. About 25 files would change for a case that cannot happen yet.
- **Why not**: more moving parts and new failure modes for no current behaviour change.

### Alternative 2: Check the parent package and repo on read

- **Pros**: a deleted package or repo hides its links even if the links were not updated.
- **Cons**: every link reader needs `EXISTS` checks in Postgres, and `NOT IN` scans of `repos FINAL` and `ossPackages FINAL` (about 26M rows) in Tinybird, re-run each time a pipe references them, about 11 times across the daily copies.
- **Why not**: cascading on write gives the same result at no read cost. The foreign keys from `package_repos` have no `ON DELETE CASCADE`, so a hard delete already has to remove the links first.

### Alternative 3: Map Sequin's delete action into Tinybird

- **Pros**: no schema change in Postgres.
- **Cons**: no datasource does this today; the other soft-deleted datasources all use `deletedAt`.
- **Why not**: it breaks the existing pattern.

## Consequences

### Positive

- Link removals reach Tinybird, so deleted links stop counting in the health score v2 and impact copies.
- Follows the existing soft-delete pattern: inline filters, no views.

### Negative

- Every new reader of `package_repos`, in Postgres or Tinybird, must remember the `deleted_at` filter.
- A package or repo deleted by hand still shows in the API and workers until its readers filter `deleted_at`.

### Risks

- A writer that deletes a package or repo without soft-deleting its links leaves the links live. Mitigation: the first such writer adds the cascade, and reviews check for it.
- The existing orphaned rows stay in Tinybird until the rebuild and backfill run.
