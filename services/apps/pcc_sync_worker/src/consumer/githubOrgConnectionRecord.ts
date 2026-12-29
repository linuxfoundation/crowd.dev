import type { QueryExecutor } from '@crowd/database'

import { githubOrgKey } from './githubOrgChecks'
import type { GithubOrgConnection } from './githubOrgConnectionPlan'

export type ConnectedGithubOrg = Pick<
  GithubOrgConnection,
  'githubOrg' | 'githubOrgId' | 'pccProjectId' | 'cdpSegmentId' | 'repoUrls'
>

export async function recordGithubOrgConnection(
  qx: QueryExecutor,
  { githubOrg, githubOrgId, pccProjectId, cdpSegmentId, repoUrls }: ConnectedGithubOrg,
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "pccGithubOrgConnections"
      ("githubOrg", "githubOrgId", "pccProjectId", "segmentId", "repoUrls")
    VALUES
      ($(githubOrg), $(githubOrgId), $(pccProjectId), $(segmentId)::uuid, $(repoUrls)::text[])
    `,
    {
      githubOrg: githubOrgKey(githubOrg),
      githubOrgId,
      pccProjectId,
      segmentId: cdpSegmentId,
      repoUrls,
    },
  )
}
