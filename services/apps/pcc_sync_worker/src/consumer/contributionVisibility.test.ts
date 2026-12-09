import { describe, expect, it } from 'vitest'

import { SegmentStatus } from '@crowd/types'

import {
  planContributionVisibility,
  readContributionVisibilityMode,
} from './contributionVisibility'
import type { FormationProject } from './contributionVisibility'

function project(overrides: Partial<FormationProject> = {}): FormationProject {
  return {
    insightsProjectId: 'insights-kmesh',
    segmentId: 'segment-kmesh',
    name: 'Kmesh',
    slug: 'kmesh',
    status: SegmentStatus.FORMATION,
    enabled: false,
    hasContributions: false,
    ...overrides,
  }
}

describe('readContributionVisibilityMode', () => {
  it('is off when nothing is set', () => {
    expect(readContributionVisibilityMode({})).toBe('off')
  })

  it.each(['on', 'dry-run'] as const)('reads %s', (mode) => {
    expect(readContributionVisibilityMode({ PCC_CONTRIBUTION_VISIBILITY_SYNC: mode })).toBe(mode)
  })

  it('stays off on a value it does not know', () => {
    expect(readContributionVisibilityMode({ PCC_CONTRIBUTION_VISIBILITY_SYNC: 'true' })).toBe('off')
  })
})

describe('planContributionVisibility', () => {
  it('shows a hidden project that has contributions', () => {
    expect(planContributionVisibility([project({ hasContributions: true })])).toEqual([
      {
        insightsProjectId: 'insights-kmesh',
        segmentId: 'segment-kmesh',
        segmentName: 'Kmesh',
        slug: 'kmesh',
        status: SegmentStatus.FORMATION,
        action: 'show',
      },
    ])
  })

  it('hides a visible project that has no contributions', () => {
    expect(planContributionVisibility([project({ enabled: true })])).toMatchObject([
      { insightsProjectId: 'insights-kmesh', action: 'hide' },
    ])
  })

  it('leaves a hidden project without contributions as it is', () => {
    expect(planContributionVisibility([project()])).toEqual([])
  })

  it('leaves a visible project with contributions as it is', () => {
    expect(
      planContributionVisibility([project({ enabled: true, hasContributions: true })]),
    ).toEqual([])
  })

  it('plans each project on its own', () => {
    const changes = planContributionVisibility([
      project({ insightsProjectId: 'insights-a', hasContributions: true }),
      project({ insightsProjectId: 'insights-b' }),
      project({ insightsProjectId: 'insights-c', enabled: true }),
    ])

    expect(changes.map((change) => [change.insightsProjectId, change.action])).toEqual([
      ['insights-a', 'show'],
      ['insights-c', 'hide'],
    ])
  })
})
