import { describe, expect, it } from 'vitest'

import { SegmentType } from '@crowd/types'

import { toCsvLine, topmostSegment } from './organizationProjectMatchPreview'

describe('topmostSegment', () => {
  it('prefers the project group, then the project, then the sub-project', () => {
    const subproject = { type: SegmentType.SUB_PROJECT, name: 'sub' }
    const project = { type: SegmentType.PROJECT, name: 'project' }
    const group = { type: SegmentType.PROJECT_GROUP, name: 'group' }

    expect(topmostSegment([subproject, project, group])).toBe(group)
    expect(topmostSegment([subproject, project])).toBe(project)
    expect(topmostSegment([subproject])).toBe(subproject)
  })

  it('puts a segment of another type after the project levels', () => {
    const noSegment = { type: SegmentType.NO_SEGMENT, name: 'none' }
    const subproject = { type: SegmentType.SUB_PROJECT, name: 'sub' }

    expect(topmostSegment([noSegment, subproject])).toBe(subproject)
  })

  it('returns nothing when there is no segment', () => {
    expect(topmostSegment([])).toBeUndefined()
  })
})

describe('toCsvLine', () => {
  it('quotes every value and separates them with commas', () => {
    expect(toCsvLine(['Hashgraph', 'keep'])).toBe('"Hashgraph","keep"')
  })

  it('doubles the quotes inside a value', () => {
    expect(toCsvLine(['The "dev team" of PR1SM'])).toBe('"The ""dev team"" of PR1SM"')
  })

  it('puts a value with line breaks on one line', () => {
    expect(toCsvLine(['first line\nsecond\r\nthird'])).toBe('"first line second third"')
  })

  it.each(['=HYPERLINK("http://example.org")', '+1', '-1', '@SUM(A1)', '  =1+1'])(
    'keeps %s from running as a spreadsheet formula',
    (value) => {
      expect(toCsvLine([value]).startsWith(`"'`)).toBe(true)
    },
  )

  it('leaves a value with a symbol in the middle as it is', () => {
    expect(toCsvLine(['A = B'])).toBe('"A = B"')
  })
})
