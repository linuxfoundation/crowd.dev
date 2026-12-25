import { dbStoreQx } from '@crowd/data-access-layer/src/queryExecutor'
import {
  MAX_STALE_GIT_LOCK_RELEASES,
  STALE_GIT_LOCK_HOURS,
  listRepeatedlyStaleGitRepos,
  markStaleGitReposStuck,
  releaseStaleGitLocks,
} from '@crowd/data-access-layer/src/repositories/gitStaleLocks'
import {
  SlackChannel,
  SlackPersona,
  escapeSlackText,
  sendSlackNotificationAsync,
} from '@crowd/slack'

import { svc } from '../main'

const RESUME_SQL =
  `UPDATE git."repositoryProcessing" SET state = 'pending', "updatedAt" = NOW() ` +
  `WHERE state = 'stuck' AND "repositoryId" = ` +
  `(SELECT id FROM public.repositories WHERE url = '<url>')`

function alertStuckRepositories(urls: string[]): Promise<boolean> {
  return sendSlackNotificationAsync(
    SlackChannel.CDP_INTEGRATIONS_ALERTS,
    SlackPersona.WARNING_PROPAGATOR,
    `${urls.length} git ${urls.length === 1 ? 'repository' : 'repositories'} stuck`,
    [
      `git-integration left a lock on these repositories for over ${STALE_GIT_LOCK_HOURS} hours, ` +
        `after ${MAX_STALE_GIT_LOCK_RELEASES} automatic releases. They are no longer processed.`,
      ...urls.map((url) => `• ${escapeSlackText(url)}`),
      'Find out why the runs never finish, then resume each repository:',
      `\`${escapeSlackText(RESUME_SQL)}\``,
    ].join('\n'),
  )
}

export async function sweepStaleGitLocks(): Promise<void> {
  const qx = dbStoreQx(svc.postgres.writer)

  const released = await releaseStaleGitLocks(qx)
  svc.log.info({ released }, 'stale git locks released')

  // Alert before marking: a failed alert leaves the repositories stale, so the next run retries.
  const stuck = await listRepeatedlyStaleGitRepos(qx)
  if (stuck.length === 0) {
    return
  }
  const urls = stuck.map((repo) => repo.url)
  if (!(await alertStuckRepositories(urls))) {
    throw new Error(`Could not post the stuck git repositories to Slack: ${urls.join(', ')}`)
  }
  await markStaleGitReposStuck(
    qx,
    stuck.map((repo) => repo.id),
  )
  svc.log.warn({ stuck: urls }, 'git repositories marked stuck')
}
