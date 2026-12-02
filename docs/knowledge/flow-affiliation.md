---
type: data-flow
slug: flow-affiliation
name: How CDP affiliates activities with organizations
repo: crowd.dev
owner: CDP team
depends_on: [model-member-identity, flow-activities, design-affiliation]
used_by: []
sources:
  - services/libs/common_services/src/services/common.member.service.ts
  - services/libs/common_services/src/services/member/update.ts
  - services/libs/common_services/src/services/member-organization.ts
  - services/libs/data-access-layer/src/member-organization-affiliation/
  - services/libs/data-access-layer/src/affiliations/
  - services/libs/data-access-layer/src/member_segment_affiliations/
  - services/libs/data-access-layer/src/members/segments.ts
  - services/libs/data-access-layer/src/organizations/projectMatches.ts
  - services/libs/data-access-layer/src/organizations/segmentProjectMatches.ts
  - services/libs/data-access-layer/src/organizations/base.ts
  - services/libs/common/src/organization.ts
  - services/apps/data_sink_worker/src/service/activity.service.ts
  - services/apps/data_sink_worker/src/service/member.service.ts
  - services/apps/profiles_worker/src/workflows/member/memberUpdate.ts
  - services/apps/profiles_worker/src/workflows/organization/organizationUpdate.ts
  - services/apps/profiles_worker/src/activities/organization/fakeAnalysis.ts
  - services/apps/cron_service/src/jobs/inferMemberOrganizationStintChanges.job.ts
  - services/apps/cron_service/src/jobs/projectNameMatchesReminder.job.ts
  - services/apps/git_integration/src/crowdgit/services/affiliation/
  - services/apps/script_executor_worker/src/workflows/recalculate-member-affiliations.ts
  - services/apps/script_executor_worker/src/workflows/block-project-organization-affiliations.ts
  - backend/src/api/public/v1/affiliations/
  - backend/src/api/public/v1/members/work-experiences/
  - backend/src/api/public/v1/members/project-affiliations/
  - backend/src/api/member/affiliation/
  - backend/src/api/organization/organizationProjectMatchesList.ts
  - backend/src/api/organization/organizationProjectMatchReject.ts
  - backend/src/services/segmentService.ts
  - backend/src/services/organizationService.ts
  - backend/src/services/member/
---

# How CDP affiliates activities with organizations

An affiliation says which organization a member worked for, or contributed on behalf of, during
a period. CDP stores the member's work history and overrides in Postgres, picks one organization
per activity, and writes it to `activityRelations.organizationId`. Tinybird and LFX Insights count
organization contributions from that column.

The tables and the two resolvers' priority orders are in
[`member-identity.md`](member-identity.md#affiliation). The architecture diagrams, including the
data model, are in [`docs/design/affiliation.md`](../design/affiliation.md). The full selection
rules for each path are next to the code, in
[`member-organization-affiliation/README.md`](../../services/libs/data-access-layer/src/member-organization-affiliation/README.md).

## Inputs

| Input                                    | Written by                                                                                                                                                                                                                                                                                                                                                   |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `memberOrganizations` (work history)     | UI and public API (`source` `ui` or caller-supplied), `members_enrichment_worker` (`enrichment-*`), `data_sink_worker` (`email-domain`, plus organizations carried in the activity payload, such as `github` from the GitHub integration or `cvent`, `tnc`, `meetings` and `committees` from `snowflake_connectors`), `git_integration` (`project-registry`) |
| `memberSegmentAffiliations`              | Per-project affiliations: the UI (`backend/src/api/member/affiliation/`), `PATCH /v1/members/{memberId}/project-affiliations/{projectId}`, and `git_integration`                                                                                                                                                                                             |
| `memberOrganizationAffiliationOverrides` | `allowAffiliation` (use this work experience or not) and `isPrimaryWorkExperience`, set from the UI, or by blocking an organization                                                                                                                                                                                                                          |
| `organizations.isAffiliationBlocked`     | Set from the UI, by `profiles_worker`'s fake-organization analysis, or by a `script_executor_worker` script. Blocking sets `allowAffiliation = false` on every work experience at that organization and deletes its project affiliations                                                                                                                     |

The `Individual - No Account` organization (`INDIVIDUAL_NO_ACCOUNT_ORGANIZATION_NAME` in
`services/libs/common/src/organization.ts`) stands for contributions made without an employer.

**Email-domain stints.** When `data_sink_worker` sees an email identity on a non-excluded domain,
it links the member to the organization that owns that domain (`source = 'email-domain'`) and
queues the activity dates in Redis. Every five minutes `cron_service` runs
`infer-member-organization-stint-changes`, which turns those dates into dated
`memberOrganizations` rows and signals a recalculation.

**Project name matches.** An organization can have the name of an LF project (CHAOSS the
project, and "CHAOSS" written as an employer). Such an organization is the project itself and
should be blocked, but a real company can share a project's name too, so a person decides. Nothing
is blocked on the name alone.

- **Detection.** When an LF segment is created (`segmentService.ts`, which `pcc_sync_worker`
  reaches through the backend's segment endpoints), and when an organization is created
  (`organizationService.ts` in `backend`, `findOrCreateOrganization` for `data_sink_worker`,
  `members_enrichment_worker` and the public API), the names are compared with
  `generateOrganizationNameVariants` (`services/libs/common/src/organization.ts`). Each match
  with an organization that is not already blocked becomes a `pending` row in
  `organizationProjectMatches`, one per organization and project: the group, project and
  sub-project levels of the same project (same PCC id, or same name) share one row, stored on the
  topmost of them.
- **Review.** Data Quality Copilot, Companies tab, issue type "Project name matches"
  (`GET /organization/project-matches`). "Block affiliations" blocks the organization and closes
  its pending rows as `approved`; "Keep affiliations"
  (`POST /organization/project-matches/:matchId/reject`) closes the row as `rejected`, and that
  pair is not raised again. Each row keeps who decided and when.
- **Reminder.** In production, `cron_service` runs `project-name-matches-reminder` every Monday
  and posts the number of pending matches, with the ten that have the most activities, to the
  `CDP_DATA_QUALITY_ALERTS` Slack channel. It sends nothing when none is pending.

Renaming an organization or a segment does not record a match, and nothing in the repository
records one for an organization and a project that both existed before detection was added. The
manual script `block-project-organization-affiliations` in `script_executor_worker` still blocks
on a same-name match (case and outer spaces ignored) without a review. Only a block made through
`organizationService.ts` closes the pending rows: an organization blocked by that script or by
`profiles_worker`'s fake-organization analysis keeps its rows `pending`. The review list and the
reminder leave those rows out while the organization is blocked.

**Repository affiliation files.** `git_integration`'s `AffiliationService` finds a
contributor-to-organization mapping file in a repository, parses it with an LLM, and writes
`memberOrganizations` rows (`project-registry`) and `memberSegmentAffiliations` rows for that
repository's project. `git."repoAffiliationRegistry"` tracks the file and the last run. It does
not start a recalculation; activities ingested afterwards use the new rows.

## Computing it

| When              | Where                                                                                                                                                | What it writes                                                               |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| Ingest            | `data_sink_worker` calls `findAffiliation` in `common.member.service.ts`                                                                             | `organizationId` on each new activity; bots get `null`                       |
| Recalculation     | `profiles_worker` workflow `memberUpdate`, activity `updateMemberAffiliations` → `refreshMemberOrganizationAffiliations`                             | Rewrites `activityRelations.organizationId` for all of a member's activities |
| Organization-wide | `profiles_worker` workflow `organizationUpdate` with `recalculateAffiliations`                                                                       | Signals `memberUpdate` for every member of the organization, 500 per run     |
| Bulk repair       | `script_executor_worker`: `recalculateMemberAffiliations` workflow, `recalculate-all-affiliations` and `recalculate-enrichment-affiliations` scripts | Same as recalculation, for many members                                      |

Every recalculation goes through `signalMemberUpdate`
(`services/libs/common_services/src/services/member/update.ts`). It signal-starts one
`memberUpdate/<memberId>` workflow on the `profiles` task queue, so concurrent requests for a
member coalesce into one pass. Callers include work-history and project-affiliation edits in
`backend`, member updates, enrichment, the stint job, and `entity_merging_worker` after a merge or
unmerge. Each caller names a `MemberUpdateSource`; the refresh's log line lists the sources of the
signals it coalesced, next to the rows it changed.

The recalculation builds a timeline from work history, per-project affiliations and email
domains, then updates `activityRelations` in batches of 5,000. It changes only Postgres; Sequin
replicates the rows to Tinybird (see [`data-flow.md`](data-flow.md)). `memberOrganizations` itself
is not replicated to Tinybird.

## Serving it

| Endpoint                                      | Auth                                         | Returns                                                                                     |
| --------------------------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `POST /v1/affiliations`                       | Static API key, scope `read:affiliations`    | Up to 100 GitHub handles per request, paginated: name, verified emails, affiliation periods |
| `GET /v1/affiliations/{githubHandle}`         | Static API key, scope `read:affiliations`    | The same for one handle                                                                     |
| `/v1/members/{memberId}/work-experiences`     | OAuth2, `read:`/`write:work-experiences`     | Work history CRUD and verification; writes trigger a recalculation                          |
| `/v1/members/{memberId}/project-affiliations` | OAuth2, `read:`/`write:project-affiliations` | Per-project affiliations                                                                    |

The affiliations endpoints match members by verified GitHub `username` identities and resolve
periods with `resolveAffiliationsByMemberIds` in
`services/libs/data-access-layer/src/affiliations/index.ts`. Static keys are stored as SHA-256
hashes in `apiKeys` and checked by `staticApiKeyMiddleware`. The OpenAPI spec is
`backend/src/api/public/openapi.yaml`. `packages_worker` reads current affiliations from the same
module (`resolveCurrentAffiliationsByMemberIds`).

## Where to look

- **Wrong organization on a new activity**: `findAffiliation`, and whether the activity's
  username is an email on an organization's verified primary domain.
- **Old activities keep a stale organization**: check that the change signalled `memberUpdate`,
  then the workflow's history in Temporal.
- **API and dashboards disagree**: the API and the recalculation use different selection code;
  see the comparison in
  [`member-organization-affiliation/README.md`](../../services/libs/data-access-layer/src/member-organization-affiliation/README.md#how-the-three-paths-differ).
- **Organization still shows after blocking**: Tinybird pipes filter on
  `organizations.isAffiliationBlocked`; check the `organizations` datasource.
- **An organization named like an LF project is not blocked**: expected until someone decides.
  Look for its row in `organizationProjectMatches` (`status`, `detectedBy`, `decidedById`). No
  row means the names did not match at creation time, one of the two was renamed later, both
  existed before detection was added, or the organization was blocked when the match was found.
