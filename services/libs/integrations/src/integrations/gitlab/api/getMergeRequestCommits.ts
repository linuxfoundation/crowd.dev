import { CommitSchema, ExpandedCommitSchema, Gitlab, OffsetPagination } from '@gitbeaker/rest'

import { timeout } from '@crowd/common'

import { IProcessStreamContext } from '../../../types'
import { GitlabApiResult, GitlabMergeRequestCommitData } from '../types'
import { RedisSemaphore } from '../utils/lock'
import { getGitlabErrorStatus, handleGitlabError, isGitlabRateLimitError } from './errorHandler'

export const getMergeRequestCommits = async ({
  api,
  projectId,
  mergeRequestIId,
  page,
  ctx,
}: {
  api: InstanceType<typeof Gitlab>
  projectId: string
  mergeRequestIId: number
  page: number
  ctx: IProcessStreamContext
}): Promise<GitlabApiResult<GitlabMergeRequestCommitData[]>> => {
  const semaphore = new RedisSemaphore({
    integrationId: ctx.integration.id,
    apiCallType: 'getMergeRequestCommits',
    maxConcurrent: 1,
    cache: ctx.cache,
    timeout: 120000,
  })

  let pagination: OffsetPagination
  const extendedCommits: ExpandedCommitSchema[] = []

  try {
    await semaphore.acquire()
    const response = await api.MergeRequests.allCommits(projectId, mergeRequestIId, {
      page,
      perPage: 20,
      showExpanded: true,
    })

    const commits = response.data as CommitSchema[]

    for (const commit of commits) {
      try {
        const extendedCommit = await api.Commits.show(projectId, commit.id, {
          stats: true,
        })
        extendedCommits.push(extendedCommit as ExpandedCommitSchema)
        await timeout(500)
      } catch (error) {
        const endpoint = `getMergeRequestCommits:getCommit:${projectId}:${commit.id}`
        const status = getGitlabErrorStatus(error)

        if (isGitlabRateLimitError(error) || status === 401 || status === 403) {
          throw handleGitlabError(error, endpoint, ctx.log)
        }

        if (status === 404) {
          ctx.log.warn({ projectId, commitId: commit.id }, 'Commit no longer exists, skipping it')
          continue
        }

        try {
          const commitWithoutStats = await api.Commits.show(projectId, commit.id)
          extendedCommits.push(commitWithoutStats as ExpandedCommitSchema)
          ctx.log.warn(
            { projectId, commitId: commit.id, status, error: error?.message },
            'Commit with stats failed, ingesting it without line counts',
          )
        } catch (retryError) {
          const retryStatus = getGitlabErrorStatus(retryError)
          if (isGitlabRateLimitError(retryError) || retryStatus === 401 || retryStatus === 403) {
            throw handleGitlabError(retryError, endpoint, ctx.log)
          }
          ctx.log.warn(
            { projectId, commitId: commit.id, status, error: retryError?.message },
            'Commit not readable with or without stats, skipping it',
          )
        }
      }
    }

    pagination = response.paginationInfo
  } catch (error) {
    throw handleGitlabError(
      error,
      `getMergeRequestCommits:${projectId}:${mergeRequestIId}`,
      ctx.log,
    )
  } finally {
    await semaphore.release()
  }

  ctx.log.debug({ extendedCommits }, 'extended commits')

  return {
    data: extendedCommits.map((commit) => ({
      data: commit,
      user: null,
    })),
    nextPage: pagination.next,
  }
}
