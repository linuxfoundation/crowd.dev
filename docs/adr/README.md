# Architecture Decision Records

Architecture Decision Records (ADRs) capture significant technical decisions made in this project, including context, alternatives considered, and consequences.

Use the `/adr` skill in Claude Code to record new ADRs or query past decisions.

## Index

| ADR                                                                | Title                                                                                                | Status                 | Date       |
| ------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------- | ---------------------- | ---------- |
| [ADR-0001](./0001-oss-packages-design-decisions.md)                | OSS packages — design decisions (living)                                                             | living                 | 2026-05-27 |
| [ADR-0003](./0003-deps-bq-table-selection.md)                      | Use DependencyGraphEdgesLatest for deps ingestion; defer DependenciesLatest until NUGET or GO needed | accepted               | 2026-05-29 |
| [ADR-0004](./0004-go-nuget-transitive-dependent-counts.md)         | Compute GO/NUGET transitive dependent counts via exact reverse closure (over HLL approximation)      | accepted               | 2026-06-23 |
| [ADR-0005](./0005-pypi-downloads-bigquery-merge-scoping.md)        | PyPI downloads via BigQuery bulk export, scoped in the Postgres merge                                | accepted               | 2026-07-01 |
| [ADR-0006](./0006-database-schema-types-as-source-of-truth.md)     | Database schema types as the source of truth                                                         | accepted               | 2026-07-09 |
| [ADR-0007](./0007-test-factory-primitives-and-defaults.md)         | Test factory primitives and defaults                                                                 | accepted               | 2026-07-10 |
| [ADR-0008](./0008-how-we-write-unit-tests.md)                      | How we write unit tests                                                                              | accepted               | 2026-07-13 |
| [ADR-0009](./0009-packagist-worker-design-decisions.md)            | Packagist worker — design decisions                                                                  | accepted               | 2026-07-13 |
| [ADR-0010](./0010-security-contacts-worker.md)                     | Security contacts — tiered extraction, confidence scoring, and Temporal batch ingestion              | accepted               | 2026-07-21 |
| [ADR-0011](./0011-mailinglist-skip-unparseable-dates.md)           | Skip mailing list activities with unparseable/implausible dates                                      | accepted               | 2026-07-19 |
| [ADR-0012](./0012-api-e2e-test-architecture.md)                    | API e2e test architecture                                                                            | accepted               | 2026-07-25 |
| [ADR-0013](./0013-api-e2e-test-suite-design.md)                    | API e2e test suite design                                                                            | accepted               | 2026-07-24 |
| [ADR-0014](./0014-collaboration-track-record-signal.md)            | Collaboration track record signal                                                                    | accepted               | 2026-07-28 |
| [ADR-0015](./0015-how-cdp-stores-member-identities.md)             | How CDP stores member identities                                                                     | accepted               | 2026-07-28 |
| [ADR-0016](./0016-akrites-cdp-public-api-authentication.md)        | Akrites → CDP public API authentication                                                              | proposed               | 2026-07-22 |
| [ADR-0017](./0017-blast-radius-pipeline-architecture.md)           | Blast radius analysis pipeline — multi-ecosystem architecture                                        | accepted               | 2026-08-11 |
| [ADR-0018](./0018-per-client-rate-limiting-members-resolve.md)     | Per-client rate limiting for `POST /members/resolve` using in-memory store                           | superseded by ADR-0040 | 2026-08-12 |
| [ADR-0019](./0019-docker-builder-runner-libc.md)                   | Same libc in Docker builder and runner                                                               | accepted               | 2026-08-27 |
| [ADR-0020](./0020-package-repo-confidence-scoring.md)              | Deterministic package→repo confidence scoring                                                        | accepted               | 2026-09-01 |
| [ADR-0021](./0021-secondary-manifest-repository-signal.md)         | Secondary manifest repository signal                                                                 | accepted               | 2026-09-01 |
| [ADR-0022](./0022-package-repo-ownership-evidence.md)              | Ownership evidence for package→repo links                                                            | accepted               | 2026-09-01 |
| [ADR-0023](./0023-cncf-maintainers-yaml-self-correction.md)        | CNCF `maintainers.yaml` as authoritative, self-correcting source                                     | accepted               | 2026-09-10 |
| [ADR-0024](./0024-critical-projects-onboarding-pipeline.md)        | Critical projects onboarding pipeline — discovery, evaluation, onboarding                            | accepted               | 2026-09-11 |
| [ADR-0025](./0025-subproject-member-merge-suggestions.md)          | Subproject member merge suggestions                                                                  | accepted               | 2026-09-11 |
| [ADR-0026](./0026-deterministic-precheck-before-llm-evaluation.md) | Deterministic pre-checks before spending an LLM call or CDP write                                    | accepted               | 2026-09-16 |
| [ADR-0027](./0027-nomerge-is-evidence-bound.md)                    | noMerge is a veto against evidence, not against member IDs forever                                   | accepted               | 2026-09-16 |
| [ADR-0028](./0028-cncf-project-wide-maintainer-authority.md)       | CNCF `.project` repo as project-wide maintainer authority                                            | accepted               | 2026-09-16 |
| [ADR-0029](./0029-typescript-project-references.md)                | TypeScript project references                                                                        | accepted               | 2026-09-22 |
| [ADR-0030](./0030-docs-readiness-worker-architecture.md)           | Docs readiness worker — architecture                                                                 | accepted               | 2026-09-23 |
| [ADR-0031](./0031-frontend-modernization.md)                       | Frontend modernization decisions                                                                     | accepted               | 2026-09-29 |
| [ADR-0032](./0032-frontend-eslint-flat-config.md)                  | Frontend ESLint 10 flat config with frozen Airbnb values                                             | accepted               | 2026-10-01 |
| [ADR-0033](./0033-connector-emit-per-call-segment.md)              | Connector emit() takes per-call segment overrides                                                    | accepted               | 2026-09-30 |
| [ADR-0034](./0034-connector-sync-deps-bag.md)                      | Connector syncs get database access through a typed per-connector deps bag                           | accepted               | 2026-10-13 |
| [ADR-0035](./0035-merge-suggestion-sources.md)                     | Track where merge suggestions come from                                                              | accepted               | 2026-10-20 |
| [ADR-0036](./0036-member-list-query-paths.md)                      | Member list query picks one of three query shapes                                                    | accepted               | 2025-11-19 |
| [ADR-0037](./0037-sched-historical-import-script.md)               | Import past Sched events with a re-runnable crowd.dev script                                         | proposed               | 2026-11-04 |
| [ADR-0038](./0038-lf-info-yaml-maintainers.md)                     | LF Release Engineering `INFO.yaml` as authoritative maintainer source                                | accepted               | 2026-11-12 |
| [ADR-0039](./0039-keep-activity-relations-unpartitioned.md)        | Keep activityRelations as a single unpartitioned table for now                                       | accepted               | 2026-11-15 |
| [ADR-0040](./0040-shared-rate-limit-members-resolve.md)            | Shared Redis store for the `POST /members/resolve` rate limit                                        | accepted               | 2026-11-23 |
| [ADR-0041](./0041-packages-db-soft-delete.md)                      | Soft delete for packages, repos and package_repos                                                    | proposed               | 2026-12-09 |
| [ADR-0042](./0042-github-repo-identity-by-database-id.md)          | Identify GitHub repos in packages-db by `databaseId`, not by URL                                     | proposed               | 2026-12-07 |
| [ADR-0043](./0043-block-known-wrong-package-repo-links.md)         | Block known wrong package→repo link clusters                                                         | proposed               | 2026-12-17 |

## Why ADRs?

The codebase is in active transition across several axes (see `AGENTS.md`). ADRs provide a durable record of:

- Why old patterns are being replaced (e.g. Sequelize → pg-promise)
- What alternatives were considered before choosing the current approach
- What trade-offs were accepted

New contributors can understand constraints without needing to ask — the reasoning is in the ADRs.
