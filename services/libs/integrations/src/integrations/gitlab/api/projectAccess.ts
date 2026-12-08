import { Gitlab } from '@gitbeaker/rest'

import { IProcessStreamContext } from '../../../types'
import { getGitlabErrorStatus, handleGitlabError, isGitlabRateLimitError } from './errorHandler'

export type GitlabProjectListing = 'issues' | 'merge_requests' | 'stars' | 'forks'

const FEATURE_SWITCHES: Record<GitlabProjectListing, { accessLevel?: string; enabled?: string }> = {
  issues: { accessLevel: 'issues_access_level', enabled: 'issues_enabled' },
  merge_requests: { accessLevel: 'merge_requests_access_level', enabled: 'merge_requests_enabled' },
  forks: { accessLevel: 'forking_access_level' },
  stars: {},
}

export const isProjectFeatureDisabled = (
  project: Record<string, unknown>,
  listing: GitlabProjectListing,
): boolean => {
  const { accessLevel, enabled } = FEATURE_SWITCHES[listing]
  return (
    (accessLevel !== undefined && project[accessLevel] === 'disabled') ||
    (enabled !== undefined && project[enabled] === false)
  )
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const isAccessError = (error: any): boolean => {
  const status = getGitlabErrorStatus(error)
  if (status !== undefined) {
    return status === 403 || status === 404
  }
  return /^40[34]\b/.test(error?.message ?? '')
}

export class GitlabProjectNotReadableError extends Error {
  constructor(projectId: string, listing: GitlabProjectListing, reason: string) {
    super(
      `GitLab project ${projectId}: ${listing} not readable with the integration token (${reason}). ` +
        'The project was deleted or the token lost access; fix the access or unmap the project.',
    )
    this.name = 'GitlabProjectNotReadableError'
  }
}

// Returning means the feature is switched off and the listing counts as empty. Anything else
// throws, so the run fails and its start point stays put until access is fixed.
export const handleProjectListingError = async (
  api: InstanceType<typeof Gitlab>,
  projectId: string,
  listing: GitlabProjectListing,
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  error: any,
  ctx: IProcessStreamContext,
): Promise<void> => {
  const endpoint = `${listing}:${projectId}`

  if (isGitlabRateLimitError(error) || !isAccessError(error)) {
    throw handleGitlabError(error, endpoint, ctx.log)
  }

  let project: Record<string, unknown>
  try {
    project = (await api.Projects.show(projectId)) as unknown as Record<string, unknown>
  } catch (projectError) {
    if (isGitlabRateLimitError(projectError) || !isAccessError(projectError)) {
      throw handleGitlabError(projectError, `project:${projectId}`, ctx.log)
    }
    throw new GitlabProjectNotReadableError(projectId, listing, projectError.message)
  }

  if (isProjectFeatureDisabled(project, listing)) {
    ctx.log.debug({ projectId, listing }, 'GitLab feature disabled on project, skipping listing')
    return
  }

  throw new GitlabProjectNotReadableError(projectId, listing, error.message)
}
