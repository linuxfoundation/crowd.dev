# packages_worker

Collects open source package data (registries, deps.dev, OSV, OpenSSF Scorecard, GitHub) into
`packages-db` and runs the pipelines built on it: package→repository mapping, security contacts,
criticality, stewardship, blast radius and member contributors. It also loads the daily Scarf
package download aggregates for LFX into Tinybird. Everything in this folder is one
npm package and one Docker image (`scripts/services/docker/Dockerfile.packages`); each
entry point under `src/bin/` runs as its own process.

Where this fits in CDP, and what reads the data, is in
[`docs/knowledge/sys-packages.md`](../../../docs/knowledge/sys-packages.md) and
[`docs/design/packages.md`](../../../docs/design/packages.md). Why it is built this way is in
[ADR-0001](../../../docs/adr/0001-oss-packages-design-decisions.md) and the other packages ADRs
listed there. Terms are defined in [`CONTEXT.md`](CONTEXT.md).

## Entry points

Each script below is `pnpm start:<name>` (production) or `pnpm dev:<name>:local` (local, loads
`backend/.env.*.local`). A Temporal entry point registers its schedules on start and then serves
its task queue. These workers use their own Temporal namespace, separate from the rest of CDP:
each one reads `CROWD_TEMPORAL_NAMESPACE`, which the service files in `scripts/services/` set to
`CROWD_PACKAGES_TEMPORAL_NAMESPACE` from the shell that runs the CLI (`default` when unset). The public API starts jobs in
`CROWD_PACKAGES_TEMPORAL_NAMESPACE` through `backend/src/db/packagesTemporal.ts`, so the two must
match or the jobs are never picked up.

| Entry point                | Task queue                 | Code                                         | Schedules it registers (UTC)                                                                                                                                                                                                                                                               |
| -------------------------- | -------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `bq-dataset-ingest`        | `bq-dataset-ingest`        | `deps-dev/`, `scorecard/`, `package-repos/`  | `osspckgs-bootstrap-weekly` Mon 02:00, `pypi-downloads-daily` 06:00, `pypi-downloads-30d-monthly` 4th 06:00, `package-repo-confidence-sweep-daily` 05:00                                                                                                                                   |
| `npm-worker`               | `npm-worker`               | `npm/`                                       | `npm-registry-ingest` 03:15, `npm-daily-downloads-backfill` 03:30, `npm-last-30d-history-backfill` 04:30, `npm-last-30d-latest-refresh` 1st 04:00                                                                                                                                          |
| `pypi-worker`              | `pypi-worker`              | `pypi/`                                      | `pypi-registry-ingest` 05:00                                                                                                                                                                                                                                                               |
| `maven-worker`             | `packages-worker`          | `maven/`                                     | `maven-ingestion` 09:00                                                                                                                                                                                                                                                                    |
| `cargo-worker`             | `cargo-worker`             | `cargo/`                                     | `cargo-registry-sync` 06:00                                                                                                                                                                                                                                                                |
| `go-worker`                | `go-worker`                | `go/`                                        | `go-version-enrich` 02:00, `go-status-enrich` 05:00                                                                                                                                                                                                                                        |
| `nuget-worker`             | `nuget-worker`             | `nuget/`                                     | `nuget-registry-ingest` 07:00                                                                                                                                                                                                                                                              |
| `rubygems-worker`          | `rubygems-worker`          | `rubygems/`                                  | `rubygems-registry-ingest` 07:00, `rubygems-critical-ingest` 09:00                                                                                                                                                                                                                         |
| `packagist-worker`         | `packagist-worker`         | `packagist/`                                 | `packagist-seed`, `packagist-downloads-30d`, `packagist-downloads-daily`, `packagist-transitive-backstop` (crons in `packagist/`)                                                                                                                                                          |
| `osv-worker`               | `osv-worker`               | `osv/`                                       | `osv-advisories-sync` 03:30                                                                                                                                                                                                                                                                |
| `security-contacts-worker` | `security-contacts-worker` | `security-contacts/`, `member-contributors/` | `security-contacts-ingestion` 06:00, `reporting-protocol-ingestion` 07:00, `governance-file-contributors-sync` 05:00, `git-activity-contributors-full-sync` 1st and 15th 06:00, `git-activity-contributors-incremental-sync` other days 06:00, `github-contributors-weekly-sync` Sun 07:00 |
| `blast-radius-worker`      | `blast-radius-worker`      | `blast-radius/`                              | None: jobs start from the public API (`submitBlastRadiusJob`)                                                                                                                                                                                                                              |
| `scarf-lfx-import`         | `scarf-lfx-import`         | `scarf-lfx/`                                 | `scarf-lfx-discovery` every 5 minutes: finds new Scarf LFX export runs in S3 and starts up to 20 `importScarfLfxRun` workflows, one per table and day, each of which replaces that day in Tinybird                                                                                         |
| `criticality-worker`       | none                       | `criticality/`                               | None: a long-running process that holds a `packages-db` connection. Impact ranking runs in the weekly deps.dev bootstrap or with `pnpm run:impact`, both calling `rank_packages_chunked()`; PageRank runs with `pnpm dev:pagerank`                                                         |
| `github-repos-enricher`    | none                       | `enricher/`                                  | None: a continuous loop that enriches GitHub repos (activity snapshot, well-known files)                                                                                                                                                                                                   |
| `dockerhub-sync`           | none                       | `dockerhub/`                                 | None: a long-running sync of Docker Hub repositories and pulls                                                                                                                                                                                                                             |

One-off backfills, run by hand: `maven-backfill`, `maven-repo-url-backfill`,
`manifest-repo-link-backfill` and `stewardship-backfill` (`src/bin/`).

`manifest-repo-link-backfill` (`pnpm backfill:manifest-repo-links`) links packages that have no live
repo link from their stored `declared_repository_url` and `homepage`, for npm, NuGet, Maven, RubyGems,
PyPI and Cargo. `--signal` defaults to `secondary` (homepage links only). Run with `--dry-run` first,
then one `--ecosystem` at a time, smallest first. Each batch logs its last id; resume an interrupted
pass with `--ecosystem <one> --after-id <id>`.

## Sources

| Source                     | Used by                                                                                                                                                                                                                                                                                                                                           |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| deps.dev BigQuery datasets | `bq-dataset-ingest` (the package universe, versions, dependencies, package→project links); see [`deps-dev/README.md`](src/deps-dev/README.md)                                                                                                                                                                                                     |
| Registry APIs              | the npm, PyPI, Maven, Cargo, Go, NuGet, RubyGems and Packagist workers; see [`npm/README.md`](src/npm/README.md) and [`packagist/README.md`](src/packagist/README.md)                                                                                                                                                                             |
| OSV                        | `osv-worker` (advisories and affected ranges)                                                                                                                                                                                                                                                                                                     |
| OpenSSF Scorecard API      | the `scorecard` job kind in `bq-dataset-ingest`                                                                                                                                                                                                                                                                                                   |
| GitHub (App)               | `github-repos-enricher`, `dockerhub-sync` (finds Dockerfiles), `security-contacts-worker` (`CROWD_GITHUB_APP_ID`, `CROWD_GITHUB_PRIVATE_KEY`, `ENRICHER_GITHUB_INSTALLATION_IDS`)                                                                                                                                                                 |
| Docker Hub                 | `dockerhub-sync`                                                                                                                                                                                                                                                                                                                                  |
| An LLM on Amazon Bedrock   | security contacts, member contributors and blast radius                                                                                                                                                                                                                                                                                           |
| Tinybird                   | the git activity contributor sync in `security-contacts-worker` (commit contributor snapshot, `CROWD_PACKAGES_TB_TOKEN`) and `scarf-lfx-import` (writes the `package_downloads_daily_*`, `scarf_companies`, `scarf_funnel_stages` and `scarf_package_owners` datasources with `CROWD_SCARF_TB_TOKEN`, counts them with `CROWD_PACKAGES_TB_TOKEN`) |
| Scarf LFX exports on S3    | `scarf-lfx-import` (daily Parquet aggregates with a `_SUCCESS` marker per run; `CROWD_SCARF_S3_*`)                                                                                                                                                                                                                                                |
| CDP database               | `bq-dataset-ingest` (Scorecard jobs read CDP's GitHub repositories) and `security-contacts-worker` (`CROWD_DB_*`)                                                                                                                                                                                                                                 |

## State

All entry points write to `packages-db`, a dedicated Postgres instance whose schema lives in
`backend/src/osspckgs/migrations` (Flyway). Connection settings come from `CROWD_PACKAGES_DB_WRITE_HOST`, `CROWD_PACKAGES_DB_PORT`,
`CROWD_PACKAGES_DB_DATABASE`, `CROWD_PACKAGES_DB_USERNAME` and `CROWD_PACKAGES_DB_PASSWORD`
(`getPackagesDbConfig()` in `src/config.ts`). `bq-dataset-ingest` and `security-contacts-worker`
also connect to the CDP database. npm, PyPI and Packagist keep progress in their own state tables (`npm_package_state`, which also holds the npm
30-day download watermarks, `npm_worker_state`, `pypi_package_state` and
`packagist_package_state`). The other registry workers (Go, Cargo, NuGet,
RubyGems, Maven) have no state table of their own; how each one picks up where it left off is in
its workflow code. Of the contributor syncs, the git activity sync keeps
progress in `repo_contributors_sync_state`, the GitHub sync records `github_contributors_checked_at`
on `repos`, and the governance file sync keeps no progress and rescans on each run. Bootstrap runs
are tracked in `osspckgs_ingest_jobs`. `scarf-lfx-import` records every export run it finds, and
whether it was imported, superseded or failed, in `scarf_lfx_import_ledger`. Rows are never deleted.
The ledger, not Temporal history, decides which run of a day is imported; the workflows only carry
the run's table, day and export ID. Next to it, `scarf_lfx_import_jobs` has a row for every request
that can start a Tinybird job, written before the request is sent, until an import saw its job end.

Each discovery pass, every 5 minutes, lists the export days of the last 14 days, twice the 7 days in
which Scarf may export a day again. It reads only the `_SUCCESS` markers of runs that are not in the
ledger and keeps at most 20 imports open, newest days first. The newest run of a table and day
replaces that day, however old it is. For a backfill, or a day re-exported later than that, start
one pass over all days by hand:

```bash
temporal workflow start --task-queue scarf-lfx-import --type discoverScarfLfxRuns \
  --input '{"fullScan": true}'
```

Tinybird accepts 5 imports, appends and replaces a minute per workspace, so all workers together
send at most one job request every 15 seconds; the next send time is kept in
`scarf_lfx_import_jobs`, so more replicas do not send faster. A full export of about 2,000 table-days
takes at least 8 hours.

A run with 0 rows deletes its day from the datasource, and for `downloaders` from
`package_downloads_daily_uniques_ds` too, because a replace with an empty file leaves the old rows in
place. An empty `company_attributes` or `company_snapshot` run sends nothing.

`company_snapshot`, `funnel_stages` and `package_owners` are daily snapshots, not download days.
`company_snapshot` holds the companies Scarf changed since its previous snapshot and is appended to
`scarf_companies` like `company_attributes`. `funnel_stages` and `package_owners` replace their
snapshot day like the download tables; the newest day is the current state, and days expire after
14 days.

Before Tinybird is called, the import reads the file's package columns. It fails when the rows,
purls or downloads differ from `_SUCCESS`, when two Scarf packages share a purl, when a column
that Tinybird requires has an empty value, or when a replace file has rows of another day. It
fails too when the Tinybird job ends with an error or quarantines rows. After the import it compares
the day in Tinybird with `_SUCCESS`, and retries a mismatch twice, 30 and 60 seconds later, in case
the count ran before the new data was visible. A run that fails one of these checks is `failed`
until a newer run of that day arrives. When the check after the import fails, the day in Tinybird can
be incomplete until then; nothing restores it.

An import that stopped waiting can leave its Tinybird job running. The next import of that table and
day waits until every such job has ended, so an old job cannot overwrite newer data. When the answer
to a request was lost, the import waits for any running job of that datasource that no row records.
A short database lock makes sure only one import at a time checks for running jobs and reserves the
next send time; no transaction stays open while Tinybird is called.

After any other error, such as a Tinybird outage, the run goes back to `pending` and a later pass
tries it again: after 5 minutes at first, then with a doubling delay of at most 6 hours. The tenth
failed attempt, about 22 hours after the first, makes it `failed` too. To try a `failed` run again
by hand, set its `status` to `pending` and its `attempts` to 0.

## Scarf LFX Tinybird token

`scarf-lfx-import` starts its jobs with `CROWD_SCARF_TB_TOKEN`, required at startup. Tinybird asks
for the workspace-wide `DATASOURCES:CREATE` scope for replaces and deletes; it covers the appends to
`scarf_companies` and reading the jobs too. Use a token of its own rather than one shared with
other services. The count queries after an import use the read token `CROWD_PACKAGES_TB_TOKEN`,
which needs `DATASOURCES:READ` on the `package_downloads_daily_*`,
`package_downloaders_daily_landing`, `scarf_companies`, `scarf_funnel_stages` and
`scarf_package_owners` datasources.

## Scarf LFX S3 configuration

`scarf-lfx-import` reads the Scarf LFX export with a read-only key for the export bucket. The same
key signs the presigned GetObject URLs that Tinybird downloads.

| Variable                           | Purpose                                                                              |
| ---------------------------------- | ------------------------------------------------------------------------------------ |
| `CROWD_SCARF_S3_URI`               | S3 location of the export, `s3://<bucket>` or `s3://<bucket>/<prefix>`               |
| `CROWD_SCARF_S3_REGION`            | S3 region of the bucket                                                              |
| `CROWD_SCARF_S3_ENDPOINT`          | Optional. Custom S3 endpoint, such as a local MinIO; empty means AWS S3              |
| `CROWD_SCARF_S3_ACCESS_KEY_ID`     | S3 credentials used to list and read the export and to presign the URLs for Tinybird |
| `CROWD_SCARF_S3_SECRET_ACCESS_KEY` | S3 credentials used to list and read the export and to presign the URLs for Tinybird |

The four variables other than `CROWD_SCARF_S3_ENDPOINT` are required at startup. The key needs only
`s3:ListBucket` on the bucket and `s3:GetObject` on its objects.

Three timeouts, in seconds, are required too: `SCARF_LFX_PRESIGN_TTL_SEC` for the presigned URLs,
`SCARF_LFX_JOB_TIMEOUT_SEC` for each Tinybird import job, and `SCARF_LFX_VERIFY_TIMEOUT_SEC`, at most
240, for each count query that checks an import.

## Running locally

Follow the [`packages-worker-setup`](../../../.claude/skills/packages-worker-setup/SKILL.md) skill:
it starts `packages-db` and Temporal, applies migrations, runs an entry point in Docker or with
`pnpm`, and lines up the Temporal settings so the API's on-demand jobs reach a local worker. Use
the `packages-worker-add-entrypoint` skill to add a new entry point. Useful scripts:

- `pnpm trigger-bootstrap:local [full|incremental] [ECOSYSTEMS]` starts a deps.dev bootstrap.
- `pnpm monitor:osspckgs:local` shows active and recent bootstrap jobs.
