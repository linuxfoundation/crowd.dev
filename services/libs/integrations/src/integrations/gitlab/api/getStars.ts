import { Gitlab, ProjectStarrerSchema } from '@gitbeaker/rest'

import { IProcessStreamContext } from '../../../types'
import { GitlabApiResult, GitlabStarData } from '../types'
import { RedisSemaphore } from '../utils/lock'
import { handleGitlabError } from './errorHandler'
import { getUser } from './getUser'

export const getStars = async ({
  api,
  projectId,
  updatedAfter,
  ctx,
}: {
  api: InstanceType<typeof Gitlab>
  projectId: string
  page: number
  updatedAfter?: string
  ctx: IProcessStreamContext
}): Promise<GitlabApiResult<GitlabStarData[]>> => {
  const semaphore = new RedisSemaphore({
    integrationId: ctx.integration.id,
    apiCallType: 'getStars',
    maxConcurrent: 1,
    cache: ctx.cache,
  })

  let stars: ProjectStarrerSchema[] = []

  try {
    await semaphore.acquire()
    stars = (await api.Projects.allStarrers(projectId)) as ProjectStarrerSchema[]
  } catch (error) {
    if (error.message === '404 Project Not Found') {
      return {
        data: [],
        nextPage: null,
      }
    }
    throw handleGitlabError(error, `getStars:${projectId}`, ctx.log)
  } finally {
    await semaphore.release()
  }

  // Starrers can't be filtered by date and come oldest first; drop stars already ingested.
  // https://docs.gitlab.com/api/project_starring/#list-users-who-starred-a-project
  if (updatedAfter) {
    const cutoff = new Date(updatedAfter).getTime()
    stars = stars.filter((star) => new Date(star.starred_since).getTime() >= cutoff)
  }

  const users = []
  for (const star of stars) {
    const user = await getUser(api, star.user.id, ctx)
    users.push(user)
  }

  ctx.log.debug({ stars, users }, 'stars')

  return {
    data: stars.map((star, index) => ({
      data: star,
      user: users[index],
    })),
    nextPage: null,
  }
}
