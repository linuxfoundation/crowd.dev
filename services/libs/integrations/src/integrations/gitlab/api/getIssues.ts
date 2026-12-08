import { Gitlab, IssueSchema, OffsetPagination } from '@gitbeaker/rest'

import { IProcessStreamContext } from '../../../types'
import { GitlabApiResult, GitlabIssueData } from '../types'
import { RedisSemaphore } from '../utils/lock'
import { handleGitlabError, isGitlabRateLimitError } from './errorHandler'
import { getUser } from './getUser'

export const getIssues = async ({
  api,
  projectId,
  page,
  updatedAfter,
  ctx,
}: {
  api: InstanceType<typeof Gitlab>
  projectId: string
  page: number
  updatedAfter?: string
  ctx: IProcessStreamContext
}): Promise<GitlabApiResult<GitlabIssueData[]>> => {
  const perPage = 20
  const semaphore = new RedisSemaphore({
    integrationId: ctx.integration.id,
    apiCallType: 'getIssues',
    maxConcurrent: 1,
    cache: ctx.cache,
  })

  let pagination: OffsetPagination
  let issues: IssueSchema[]

  try {
    await semaphore.acquire()
    const response = await api.Issues.all({
      projectId,
      page,
      perPage,
      updatedAfter,
      showExpanded: true,
    })

    issues = response.data as IssueSchema[]
    pagination = response.paginationInfo
  } catch (error) {
    if (
      !isGitlabRateLimitError(error) &&
      (error.message === '403 Forbidden' || error.message === '404 Project Not Found')
    ) {
      return {
        data: [],
        nextPage: null,
      }
    }
    throw handleGitlabError(error, `getIssues:${projectId}`, ctx.log)
  } finally {
    await semaphore.release()
  }

  const users = []
  for (const issue of issues) {
    const user = await getUser(api, issue.author.id, ctx)
    users.push(user)
  }

  ctx.log.debug({ issues, users }, 'issues')

  return {
    data: issues.map((issue, index) => ({
      data: issue,
      user: users[index],
    })),
    nextPage: pagination.next,
  }
}
