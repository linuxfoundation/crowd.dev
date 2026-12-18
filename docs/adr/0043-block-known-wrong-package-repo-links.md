# ADR-0043: Block known wrong package→repo link clusters

**Date**: 2026-12-17
**Status**: proposed
**Deciders**: Justin Woo

## Context

Some repos collect thousands of package links that are wrong as a group: npm's placeholder repos
for removed and deprecated packages (`npm/security-holder`, `npm/deprecate-holder`), PyPI's
packaging template (`pypa/sampleproject`), and deps.dev `GO_ORIGIN` mapping every path under
the `go-micro.dev` vanity domain onto `micro/go-micro`. The scoring evidence from
[ADR-0020](./0020-package-repo-confidence-scoring.md), [ADR-0021](./0021-secondary-manifest-repository-signal.md)
and [ADR-0022](./0022-package-repo-ownership-evidence.md) cannot tell these apart from real links,
so they still become a package's best repo in the API and in `ossPackages_enriched`
(linuxfoundation/lfx-cdp-insights-ops#1285).

## Decision

A hand-maintained `package_repo_blocks` table in packages-db lists blocked repos by URL, each
optionally scoped to one deps.dev provenance. Every writer and the rescore look the block up with
`package_repo_blocked(url, provenance)`, store the result on the link as `package_repos.blocked`
and pass it to `package_repo_confidence()`, which scores a blocked link at the 0.05 floor. Best-link
picks (`BEST_REPO_LINK_JOIN`, `bestRepoLinkOrderBy` callers, `ossPackages_enriched`) skip blocked
links, and blocked links do not count as competing GitHub links. Nothing is deleted.

## Details

- `package_repo_confidence()` is `IMMUTABLE` and cannot read a table, so the flag is a parameter,
  as `competing_github` is.
- The flag follows the stored row through `KEEP_HIGHEST_CONFLICT_UPDATE`: it moves with
  `provenance`, so a provenance-scoped block lifts when a stronger unscoped claim takes the row.
- Adding or removing a block takes effect on the next rescore of that repo's links
  (`CALL rescore_package_repo_confidence(ARRAY[<repo id>])`, or the daily sweep). Non-GitHub
  siblings that gain or lose the competing-GitHub penalty settle on the sweep after that.
- The API's fallback to `packages.repository_url` is hidden when that URL is blocked without a
  provenance scope.
- `blocked` reaches Tinybird as `packageRepos.blocked` (`UInt8`, default 0). Only blocked rows are
  rewritten, so no Sequin backfill is needed. The column is pushed before the migration: a row
  replicated before the column exists keeps 0 until its next write.

## Alternatives Considered

### Alternative 1: Soft-delete the links

- **Pros**: no new column; every reader already filters `deleted_at`.
- **Cons**: the next ingest re-declares the link and `KEEP_HIGHEST_CONFLICT_UPDATE` revives it;
  the block would have to be re-applied after every ingest.
- **Why not**: blocking must survive ingest and rescore without a separate job.

### Alternative 2: Score-only penalty, no stored flag

- **Pros**: one change, in the scoring function.
- **Cons**: a package whose only link is blocked still shows that link as its best repo, and
  every reader would need to know the floor value to filter on it.
- **Why not**: blocked packages must show no repo.

### Alternative 3: Filter by URL at read time

- **Pros**: no writer changes.
- **Cons**: every read path, in Postgres and Tinybird, joins the block table and repeats the
  provenance rule; Tinybird has no copy of the table.
- **Why not**: the same drift problem ADR-0020 removed from the read side.

## Consequences

### Positive

- The listed clusters stop being best repos in the API and in `ossPackages_enriched`, and stay
  blocked through ingest and rescore.
- Adding a cluster is one row and one targeted rescore.

### Negative

- Another parameter on `package_repo_confidence()`; the 11-argument overload stays for the
  rolling deploy and needs a cleanup migration.
- A repo-wide block also hides that repo's legitimate links (the `sampleproject` package itself
  for `pypa/sampleproject`).
- Readers that count all links per repo (the health score v2 and impact breakdown pipes) still
  include blocked links until they filter `blocked = 0`.

### Risks

- The list is manual and can go stale. Mitigation: each row carries a reason, and the cluster
  check query in #1285 can be re-run to review it.
- Writers deployed before the migration call the 11-argument overload, which scores as unblocked.
  Mitigation: the daily sweep re-applies blocks; deploy the migration before the workers.
