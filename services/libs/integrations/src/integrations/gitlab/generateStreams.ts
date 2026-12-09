import { GenerateStreamsHandler } from '../../types'
import { GitLabSettings, GitlabRootStream, GitlabStreamType } from './types'

// Covers clock skew and GitLab bumping updated_at a few seconds after an approval or note.
const INCREMENTAL_OVERLAP_MS = 10 * 60 * 1000

export const getIncrementalUpdatedAfter = (
  lastSuccessfulRunStartedAt: string | undefined,
): string | undefined => {
  if (!lastSuccessfulRunStartedAt) {
    return undefined
  }

  const start = new Date(lastSuccessfulRunStartedAt).getTime()
  return new Date(start - INCREMENTAL_OVERLAP_MS).toISOString()
}

const handler: GenerateStreamsHandler = async (ctx) => {
  const settings = ctx.integration.settings as GitLabSettings
  // Collect all project IDs and paths from user projects and group projects
  const allProjects = [
    ...settings.userProjects.map((project) => ({
      id: project.id.toString(),
      path_with_namespace: project.path_with_namespace,
      enabled: project.enabled,
    })),
    ...Object.values(settings.groupProjects).flatMap((projects) =>
      projects.map((project) => ({
        id: project.id.toString(),
        path_with_namespace: project.path_with_namespace,
        enabled: project.enabled,
      })),
    ),
  ]

  const projects = allProjects.filter((project) => project.enabled)

  const updatedAfter = ctx.onboarding
    ? undefined
    : getIncrementalUpdatedAfter(await ctx.getLastSuccessfulRunStartedAt())

  ctx.log.info(
    { updatedAfter: updatedAfter ?? 'full history' },
    'Generating GitLab streams for projects:',
    projects,
  )

  await ctx.publishStream<GitlabRootStream>(GitlabStreamType.ROOT, {
    projects,
    updatedAfter,
  })
}

export default handler
