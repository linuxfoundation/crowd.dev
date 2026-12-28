import type { QueryExecutor } from '@crowd/database'

import { githubOrgKey } from './githubOrgChecks'
import type { GithubOrgConnection } from './githubOrgConnectionPlan'

export type ConnectedGithubOrg = Pick<
  GithubOrgConnection,
  'githubOrg' | 'pccProjectId' | 'cdpSegmentId' | 'repoUrls'
>

export async function recordGithubOrgConnection(
  qx: QueryExecutor,
  { githubOrg, pccProjectId, cdpSegmentId, repoUrls }: ConnectedGithubOrg,
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "pccGithubOrgConnections" ("githubOrg", "pccProjectId", "segmentId", "repoUrls")
    VALUES ($(githubOrg), $(pccProjectId), $(segmentId)::uuid, $(repoUrls)::text[])
    `,
    { githubOrg: githubOrgKey(githubOrg), pccProjectId, segmentId: cdpSegmentId, repoUrls },
  )
}
