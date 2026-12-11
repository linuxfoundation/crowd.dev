# ADR-0042: Identify GitHub repos in packages-db by `databaseId`, not by URL

**Date**: 2026-12-07
**Status**: proposed
**Deciders**: Justin Woo

## Context

packages-db knows a repo only by the URL a package declared (`repos.url`, canonicalized per
ADR-0001). When a GitHub repo is renamed or transferred, that URL stops matching the one CDP
tracks, so the repo's packages drop off their Insights project. The package→repo POC found 48,739
linked GitHub repos renamed or transferred; resolving them adds 26,440 packages and 7.5B monthly
downloads to existing projects. The GitHub enricher already queries `repository(owner, name)` for
every GitHub repo on its normal cycle, and GitHub follows renames there, so the current name and a
stable id are one field away. Gerrit-hosted projects (OpenStack, ONAP, O-RAN, OpenDaylight, fd.io)
have the same problem with GitHub mirrors, but GitHub doesn't report those, so they need their own
source (lfx-cdp-insights-ops#1300).

GitHub's GraphQL node `id` was checked for stability on 2026-12-07. Old and new names resolve to
the same `id` and `databaseId` (`facebook/react` → `react/react`, `visionmedia/debug` →
`debug-js/debug`, `zeit/ms` → `vercel/ms`). But one repo has two node id spellings: legacy
(`MDEwOlJlcG9zaXRvcnkxMDI3MDI1MA==`, base64 of `010:Repository10270250`) and next
(`R_kgDOAJy2Kg`, msgpack of `[0, 10270250]`, returned with `X-Github-Next-Global-ID: 1` and by
default for newer repos). Both encode `databaseId` and nothing else. CDP stores REST `node_id` in
`integration.sync_units.channelId`, which is the legacy spelling for older repos.

## Decision

Add two columns to `repos`, filled by the GitHub enricher on every cycle and replicated to the
Tinybird `repos` datasource: `github_id` (`BIGINT`, GitHub's numeric `databaseId`) and
`current_url` (GitHub's `url` for the repo now, canonicalized the same way as `repos.url`).
`repos.url` stays the declared URL and nothing is merged, rewritten or deleted: rows with the same
`github_id` are the same repo. Matching packages-db repos to CDP repos (lfx-cdp-insights-ops#1301)
uses `url`, `current_url` or `github_id`, and Gerrit mirrors live in a separate packages-db table
keyed by URL (Gerrit URL → mirror URL, with the rule that matched), replicated to Tinybird
alongside `repos`.

## Alternatives Considered

### Alternative 1: Store the GraphQL node id string

- **Pros**: Matches `sync_units.channelId` byte for byte today, for repos CDP syncs with legacy ids.
- **Cons**: The same repo has two spellings. Newer repos only have the next format, and GitHub has
  announced a move of all ids to it, at which point stored legacy ids stop matching fresh ones.
- **Why not**: The node id is derived from `databaseId`. Storing the number avoids the two-format
  problem; comparing with CDP decodes `channelId` to its number first.

### Alternative 2: An alias table (old URL → new URL)

- **Pros**: Explicit; can also hold Gerrit mirrors and manual aliases in one place.
- **Cons**: Needs a writer to detect renames and keep pairs current through chains of renames
  (`guille/ms.js` → `zeit/ms` → `vercel/ms`). The enricher already sees the answer per repo.
- **Why not**: A per-row id and current URL give the same matches with no pair maintenance. Mirrors
  still need a table because nothing per-row says "this is a mirror", so they get one.

### Alternative 3: Rewrite `repos.url` to the current URL, or merge renamed rows

- **Pros**: One row per repo; existing URL joins pick up renames without changes.
- **Cons**: `repos.url` is `UNIQUE`, and several declared URLs often resolve to one repo whose row
  already exists (`guille/ms.js` and `zeit/ms` → `vercel/ms`). Rewriting them collides, so it means
  merging rows: re-pointing `package_repos.repo_id` and dropping derived rows, as
  `V1784718693__merge_case_duplicate_github_repos.sql` did for ~40k case duplicates. Registry
  workers insert the declared URL when it is missing, so the old row comes back on their next sync.
  Tinybird's `repos` is a ReplacingMergeTree keyed on `url`, so it keeps the old row too.
- **Why not**: A recurring merge job and its replication churn, for a lookup that two extra columns
  answer.

### Alternative 4: Mirror URLs as columns on `repos`

- **Pros**: No new table.
- **Cons**: The Gerrit side isn't a packages-db repo (packages declare the GitHub mirror), so the
  row to hang it on doesn't exist. A mirror pair also carries its own state (rule, last HEAD check).
- **Why not**: A separate table fits the data and keeps `repos` enricher-owned.

## Consequences

### Positive

- Renamed and transferred repos can match CDP by `current_url` or by id, with no alias upkeep.
- Rows declared under several old names of one repo are recognizable as one repo by `github_id`.
- packages-db repos can match CDP `sync_units` by id as well as by URL.
- No change to `repos.url`, `package_repos` or any existing writer besides the enricher.

### Negative

- Two more columns on a large, replicated table; every enricher pass writes them.
- Until a repo's next enricher pass, `github_id` and `current_url` are NULL, so matches fill in
  over one enricher cycle.
- Matching with CDP by id needs a small decoder from either node id spelling to `databaseId`.

### Risks

- A declared URL can be re-pointed to a different repo (owner deletes it and someone recreates the
  name). The enricher overwrites both columns each pass, so the row follows whatever the URL
  resolves to now, as the rest of its metadata already does.
- `current_url` changes are only picked up on the enricher's interval
  (`ENRICHER_REPO_UPDATE_INTERVAL_HOURS`), so a fresh rename is matched one cycle late.
- Tinybird ignores JSON fields its schema doesn't list, so rows the enricher writes before the
  datasource change is deployed reach Tinybird without the two values until their next pass. Push
  the datasource before deploying the enricher. Both columns are nullable and appended at the end of
  the schema, after `deletedAt` (ADR-0041).
