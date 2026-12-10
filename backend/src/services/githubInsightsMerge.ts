import { isEmpty, pickBy } from 'lodash'

import { IGithubInsights } from '@/types/githubTypes'
import { ICreateInsightsProject } from '@crowd/data-access-layer/src/collections'

type GithubInsightsProjectFields = Pick<
  ICreateInsightsProject,
  'description' | 'github' | 'keywords' | 'logoUrl' | 'name' | 'twitter' | 'website'
>

export type CuratedInsightsProject = Partial<GithubInsightsProjectFields> &
  Pick<ICreateInsightsProject, 'isLF'>

function githubInsightsToProjectFields(insights: IGithubInsights): GithubInsightsProjectFields {
  return {
    description: insights.description,
    github: insights.github,
    keywords: insights.topics,
    logoUrl: insights.logoUrl,
    name: insights.name,
    twitter: insights.twitter,
    website: insights.website,
  }
}

// The segment decides: a formation or prospect project is not LF on Insights, but it is curated.
function isLfProject(
  segment: { isLF?: boolean } | null,
  project: { isLF?: boolean } | null,
): boolean {
  return segment?.isLF ?? project?.isLF ?? false
}

export function mergeGithubInsightsIntoProject(
  current: CuratedInsightsProject | null,
  segment: { isLF?: boolean } | null,
  insights: IGithubInsights,
): Partial<GithubInsightsProjectFields> {
  const fields = githubInsightsToProjectFields(insights)
  if (!current || !isLfProject(segment, current)) {
    return fields
  }
  return pickBy(
    fields,
    (value, key) => isEmpty(current[key as keyof GithubInsightsProjectFields]) && !isEmpty(value),
  )
}
