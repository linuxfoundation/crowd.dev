import { Gitlab, MergeRequestSchema, OffsetPagination } from '@gitbeaker/rest'

import { IProcessStreamContext } from '../../../types'
import { GitlabApiResult, GitlabMergeRequestData } from '../types'
import { RedisSemaphore } from '../utils/lock'
import { getUser } from './getUser'
import { handleProjectListingError } from './projectAccess'

export const getMergeRequests = async ({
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
}): Promise<GitlabApiResult<GitlabMergeRequestData[]>> => {
  const perPage = 20

  const semaphore = new RedisSemaphore({
    integrationId: ctx.integration.id,
    apiCallType: 'getMergeRequests',
    maxConcurrent: 1,
    cache: ctx.cache,
  })

  let pagination: OffsetPagination | undefined
  let mergeRequests: MergeRequestSchema[] = []

  try {
    await semaphore.acquire()
    const response = await api.MergeRequests.all({
      projectId,
      page,
      perPage,
      updatedAfter,
      showExpanded: true,
    })

    mergeRequests = response.data as MergeRequestSchema[]
    pagination = response.paginationInfo
  } catch (error) {
    await handleProjectListingError(api, projectId, 'merge_requests', error, ctx)
    return {
      data: [],
      nextPage: null,
    }
  } finally {
    await semaphore.release()
  }

  const users = []
  for (const mr of mergeRequests) {
    const user = await getUser(api, mr.author.id, ctx)
    users.push(user)
  }

  return {
    data: mergeRequests.map((mr, index) => ({
      data: mr,
      user: users[index],
    })),
    nextPage: pagination.next,
  }
}
