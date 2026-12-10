---
type: system
slug: sys-connectors
name: Connector framework (integrations v2)
repo: crowd.dev
owner: CDP team
depends_on: [sys-cdp, flow-activities]
used_by: []
sources:
  - services/libs/connectors/
  - services/apps/connectors_worker/
  - services/libs/data-access-layer/src/connectors/
  - services/libs/data-access-layer/src/octolens/
  - services/libs/data-access-layer/src/credly/
  - services/libs/data-access-layer/src/sessionize/
---

# Connector framework (integrations v2)

The Temporal-based framework that pulls activities from source platforms and hands them to
`data_sink_worker`. Its model and the rules every connector follows are in
[`services/libs/connectors/README.md`](../../services/libs/connectors/README.md). The short
version: an integration owns one sync unit per channel and sync, and the channel is the mapping
to a segment.

## Where things are

| What                                             | Where                                                                                                           |
| ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------- |
| Manifests (GitHub, Octolens, Credly, Sessionize) | `services/libs/connectors/src/connectors/<platform>/`                                                           |
| Framework types, emit, registry                  | `services/libs/connectors/src/` (`types.ts`, `emit.ts`, `registry.ts`)                                          |
| HTTP client, error classes, token pool           | `services/libs/connectors/src/http/`, `src/pool/`                                                               |
| Credentials                                      | `services/libs/connectors/src/credentials.ts`                                                                   |
| Registration, dispatcher, sync runs              | `services/apps/connectors_worker/src/` (`main.ts`, `workflows/`, `activities/`)                                 |
| GitHub onboarding, lifecycle, renames            | `services/apps/connectors_worker/src/` (`onboardGithubRepo.ts`, `githubLifecycle.ts`, `githubRenames.ts`)       |
| Sessionize event matching (daily 05:30 UTC)      | `services/apps/connectors_worker/src/sessionizeEventMatching.ts`, table `integration."sessionizeEventMappings"` |
| Sync unit, shadow and completeness DAL           | `services/libs/data-access-layer/src/connectors/`                                                               |
| Platform-specific DAL                            | `services/libs/data-access-layer/src/octolens/`, `src/credly/`, `src/sessionize/`                               |

## Tables

| Table                                                    | Holds                                                                           |
| -------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `public.integrations`                                    | One destination per (platform, subproject segment)                              |
| `integration.sync_units`                                 | One row per (integration, channel, sync): status, schedule, watermark           |
| `integration.sync_shadow_records`                        | Records from units with `emitEnabled = false`                                   |
| `integration."octolensKeywordMappings"`                  | Octolens keyword → subproject routing (fan-out exception)                       |
| `integration."credlyTemplateMappings"`, `"credlyBadges"` | Credly resolver decisions (mapped/held, drives onboarding only) and badge state |

## Sync unit claims

- The dispatcher claims a due unit by setting `lockedAt`; the claim is a 5-minute lease. Each tick it re-claims lapsed leases and renews the ones whose `syncRun` workflow is still running, so a long run stays claimed.
- `executeSync` re-asserts the claim before reading the unit and stores its Temporal workflow `runId` in `claimRunId`.
- Every run-end write (success, finished, partial, park, failure, the in-run deferral and the timeout recorder) only applies while `claimRunId` still holds that run's `runId`. An activity that Temporal timed out but that kept running writes nothing once a newer run has claimed the unit, and logs `sync_run_claim_lost`.

## Octolens keyword backfill

Each Octolens workspace has one `mentionPoll` unit on the segment-less anchor. A poll only reads
mentions from its start date on; older mentions of a keyword arrive through a keyword backfill.

- `octolensKeywordMappings."backfillQueuedAt"` is NULL while a mapping's keyword history still has
  to be fetched. The mapping upsert clears it when a mapping is new, reactivated or moved to
  another subproject; mappings active when the column was added start as queued.
- After a workspace's discovery reconciles, it queues those keywords on the workspace's unit
  watermark (`backfill`, restarting any pending cursor for them) and marks them queued, in one
  transaction, under a per-workspace advisory lock that makes an overlapping discovery attempt
  re-read what is still unqueued. The watermark is only written while no poll run holds the unit, so a busy unit
  leaves the keywords for the next hourly discovery run. An incomplete snapshot queues nothing.
- A re-fetched mention keeps a channel it is already stored with: before emitting, the poll looks
  up existing `activityRelations` rows by (timestamp, platform, type, sourceId, segment), one
  batched index lookup per page, because the channel is part of the dedup key and a second mapped
  keyword would otherwise pick a different one.
- `backfill-octolens-mentions --workspace <name> (--keywords | --from)` still exists for manual
  re-fetches.

## Sessionize event export

The `eventExport` sync (`services/libs/connectors/src/connectors/sessionize/syncs/`) has one unit
per Sessionize event and downloads the organizer's Excel exports.

- Ongoing event: every run, once a day, sends every submitted session, so a status change, an
  edit or a speaker added later reaches the existing activity. The export has no last-updated
  column, hence the full load.
- Ended event (two days after its end date): one full load of all submissions plus a spoke-at
  activity per accepted speaker, then the unit stops (`finished`). It is not loaded again.
  It is not finished on an export that looks broken: an all-sessions export with less than half
  the rows of the last good run, accepted sessions with an empty accepted export, or an empty
  all-sessions export beside an accepted export with rows, fail the run with `provider.contract`.
- Each activity carries the speaker's `firstName` and `lastName` as typed in Sessionize (a part
  that holds an `@` is left out, so no email reaches the attributes), and the event's `eventStart`
  and `eventEnd`. The data lake models show the speaker name per proposal,
  and the member display name can come from another source after a merge.
- Each activity carries four attributes from `integration."sessionizeEventMappings"`, which the
  data lake models read: `catalogueEventId` (the `EVENT_ID` of `analytics.silver_dim.events`, of
  any source), `catalogueSource`, `cfpStart` and `cfpEnd`. The call-for-papers dates are the
  wall-clock times of the Sessionize organizer console and carry no time zone. A null value is left
  out, like every other attribute. A load replaces the attributes of an activity, so a changed
  or removed mapping value reaches an ended event only through a new load of its unit, and
  activities loaded before these attributes existed need one such load.
- A load records the `cventEventId` it used in the unit watermark. The daily matching run sets a
  finished unit `active` again for one load when that value differs from the mapping, so a Cvent
  id that is set or corrected after the event ended reaches its activities. The reloads are spaced
  120 seconds apart. A unit finished before the watermark had this key reloads once when its
  mapping has a Cvent id. A finished unit and a unit paused by hand look the same, so set
  `dead_letter` to keep a finished Sessionize unit stopped (the daily run revives a
  `decommissioned` unit of a matched event).
- An event confirmed on the review page before the catalogue has it is stored without a Cvent id.
  The daily matching run fills the id when it later matches the event to the same project, and
  logs `sessionize_cvent_id_filled`. It never replaces a Cvent id of a reviewed event.
- A speaker without one valid email address gives no activity; the run counts these rows in its
  skipped log (`withoutEmail`).
- A row of the events team account (`EVENTS_TEAM_EMAILS` in the mapper) gives no activity: these
  rows are test submissions and schedule items. The run counts them as `eventsTeam`.
- The company website is free text, so its domain is sent as an organization identity that is not
  verified. The data sink then links the speaker only to an organization it finds by the company
  name, and creates none.
- An accepted session with no scheduled slot gives no spoke-at activity; the run counts it as
  `withoutSlot`.
- Only submissions dated from 24 hours before the start of the last completed run are sent as
  live data; everything else passes `backfill: true`, so the records-delivered monitor counts new
  submissions only. Export times are the event's local time without a zone, hence the margin.
  A run that runs out of budget commits nothing and repeats.
- A 403 on an export means the account is not on the event's content team: the unit fails with
  `provider.access_denied` and is dead-lettered on its third failed run in a row. A 403 that
  carries `retry-after` or `x-ratelimit-remaining: 0` is a rate limit instead: the unit waits and
  runs again.

## Decisions

- [Integration Builder v2 architecture](https://linuxfoundation-dxwx.dsp.so/CQLF4CI1-integration-builder-v2-nango-deprecation)
  ([lfx-cdp-insights-ops#28](https://github.com/linuxfoundation/lfx-cdp-insights-ops/issues/28)):
  one model for every integration, one sync unit per (channel, sync).
- [ADR-0033](../adr/0033-connector-emit-per-call-segment.md): per-call segment overrides on
  `emit()`, the fan-out exception Octolens uses.
- [ADR-0034](../adr/0034-connector-sync-deps-bag.md): syncs reach the database through a typed
  per-connector deps bag.
