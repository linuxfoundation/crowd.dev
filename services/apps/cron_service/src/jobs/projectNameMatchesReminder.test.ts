import { describe, expect, it } from 'vitest'

import {
  IPendingProjectNameMatches,
  MAX_LISTED_MATCHES,
  buildProjectNameMatchesReminder,
} from './projectNameMatchesReminder'

const match = (displayName: string, matchedSegmentName = displayName, activityCount = 0) => ({
  displayName,
  matchedSegmentName,
  activityCount,
})

const pending = (rows: IPendingProjectNameMatches['rows'], count = rows.length) => ({ count, rows })

describe('buildProjectNameMatchesReminder', () => {
  it('sends nothing when no company is waiting', () => {
    expect(buildProjectNameMatchesReminder(pending([]))).toBeNull()
  })

  it('says how many matches are waiting and what to do with them', () => {
    const reminder = buildProjectNameMatchesReminder(
      pending([match('Hashgraph', 'Hashgraph Foundation', 1200), match('CHAOSS')]),
    )

    expect(reminder?.title).toBe('Companies with the name of an LF project')
    expect(reminder?.sections[0].text).toContain('2 name matches are waiting for a decision.')
    expect(reminder?.sections[0].text).toContain('*Block affiliations*')
    expect(reminder?.sections[0].text).toContain('*Keep affiliations*')
  })

  it('uses the singular for one match', () => {
    const reminder = buildProjectNameMatchesReminder(pending([match('CHAOSS')]))

    expect(reminder?.sections[0].text).toContain('1 name match is waiting for a decision.')
  })

  it('lists each company with the project it matches and its activity', () => {
    const reminder = buildProjectNameMatchesReminder(
      pending([match('Hashgraph', 'Hashgraph Foundation', 1200)]),
    )

    expect(reminder?.sections[1].text).toBe(
      '• *Hashgraph* has the name of the LF project *Hashgraph Foundation* (1200 activities)',
    )
  })

  it('lists at most ten companies and counts the rest', () => {
    const rows = Array.from({ length: MAX_LISTED_MATCHES }, (_, index) => match(`Company ${index}`))

    const reminder = buildProjectNameMatchesReminder(pending(rows, 14))

    const lines = reminder?.sections[1].text.split('\n') ?? []
    expect(lines).toHaveLength(MAX_LISTED_MATCHES + 1)
    expect(lines[lines.length - 1]).toBe('… and 4 more')
  })

  it('uses the singular for one activity', () => {
    const reminder = buildProjectNameMatchesReminder(pending([match('CHAOSS', 'CHAOSS', 1)]))

    expect(reminder?.sections[1].text).toContain('(1 activity)')
  })

  it('leaves the list out when the count is positive but no row came back', () => {
    const reminder = buildProjectNameMatchesReminder(pending([], 1))

    expect(reminder?.sections).toHaveLength(1)
  })

  it('links to the review page when the frontend url is known', () => {
    const reminder = buildProjectNameMatchesReminder(
      pending([match('CHAOSS')]),
      'https://cdp.example.org/',
    )

    expect(reminder?.sections[0].text).toContain(
      '<https://cdp.example.org/data-quality-assistant?issueType=project-matches#organization|Data Quality Copilot → Companies → Issue type → Project name matches>',
    )
  })

  it('names the page without a link when the frontend url is missing', () => {
    const reminder = buildProjectNameMatchesReminder(pending([match('CHAOSS')]))

    expect(reminder?.sections[0].text).toContain(
      'Review them in Data Quality Copilot → Companies → Issue type → Project name matches.',
    )
  })

  it('escapes names so they cannot inject slack markup', () => {
    const reminder = buildProjectNameMatchesReminder(pending([match('<!channel> & Co')]))

    expect(reminder?.sections[1].text).toContain('*&lt;!channel&gt; &amp; Co*')
  })
})
