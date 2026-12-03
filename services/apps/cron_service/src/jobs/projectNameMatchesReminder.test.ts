import { describe, expect, it } from 'vitest'

import {
  IPendingProjectNameMatches,
  MAX_LISTED_MATCHES,
  buildProjectNameMatchesReminder,
} from './projectNameMatchesReminder'

type Row = IPendingProjectNameMatches['rows'][number]

const match = (
  displayName: string,
  matchedSegmentName = displayName,
  activityCount = 0,
  recommendation: Row['recommendation'] = null,
): Row => ({
  displayName,
  matchedSegmentName,
  activityCount,
  recommendation,
})

const NOTHING_ANALYZED = { block: 0, keep: 0, unsure: 0, notAnalyzed: 0 }

const pending = (
  rows: Row[],
  count = rows.length,
  recommendations: Partial<IPendingProjectNameMatches['recommendations']> = {},
): IPendingProjectNameMatches => ({
  count,
  rows,
  recommendations: { ...NOTHING_ANALYZED, ...recommendations },
})

const sectionTitled = (
  reminder: ReturnType<typeof buildProjectNameMatchesReminder>,
  title: string,
) => reminder?.sections.find((section) => section.title === title)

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

    expect(sectionTitled(reminder, 'Most active first')?.text).toBe(
      '• *Hashgraph* has the name of the LF project *Hashgraph Foundation* (1200 activities) · not analyzed yet',
    )
  })

  it.each([
    ['block', 'AI suggests: block affiliations'],
    ['keep', 'AI suggests: keep affiliations'],
    ['unsure', 'AI is unsure'],
  ] as const)('says next to a company that the analysis answered %s', (recommendation, label) => {
    const reminder = buildProjectNameMatchesReminder(
      pending([match('CHAOSS', 'CHAOSS', 3, recommendation)], 1, { [recommendation]: 1 }),
    )

    expect(sectionTitled(reminder, 'Most active first')?.text).toBe(
      `• *CHAOSS* has the name of the LF project *CHAOSS* (3 activities) · ${label}`,
    )
  })

  it('counts the matches by what the AI suggests', () => {
    const reminder = buildProjectNameMatchesReminder(
      pending([match('CHAOSS')], 9, { block: 3, keep: 2, unsure: 3, notAnalyzed: 1 }),
    )

    expect(sectionTitled(reminder, 'What the AI suggests')?.text.split('\n')).toEqual([
      '• *Block affiliations* suggested: 3. Nothing is blocked until someone confirms.',
      '• *Keep affiliations* suggested: 2.',
      '• AI is unsure: 3. Affiliations stay until someone decides.',
      '• Not analyzed yet: 1.',
    ])
  })

  it('leaves out the groups that have no match', () => {
    const reminder = buildProjectNameMatchesReminder(pending([match('CHAOSS')], 2, { unsure: 2 }))

    expect(sectionTitled(reminder, 'What the AI suggests')?.text).toBe(
      '• AI is unsure: 2. Affiliations stay until someone decides.',
    )
  })

  it('leaves the suggestions out when no group has a match', () => {
    const reminder = buildProjectNameMatchesReminder(pending([match('CHAOSS')]))

    expect(sectionTitled(reminder, 'What the AI suggests')).toBeUndefined()
  })

  it('lists at most ten companies and counts the rest', () => {
    const rows = Array.from({ length: MAX_LISTED_MATCHES }, (_, index) => match(`Company ${index}`))

    const reminder = buildProjectNameMatchesReminder(pending(rows, 14))

    const lines = sectionTitled(reminder, 'Most active first')?.text.split('\n') ?? []
    expect(lines).toHaveLength(MAX_LISTED_MATCHES + 1)
    expect(lines[lines.length - 1]).toBe('… and 4 more')
  })

  it('uses the singular for one activity', () => {
    const reminder = buildProjectNameMatchesReminder(pending([match('CHAOSS', 'CHAOSS', 1)]))

    expect(sectionTitled(reminder, 'Most active first')?.text).toContain('(1 activity)')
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

    expect(sectionTitled(reminder, 'Most active first')?.text).toContain(
      '*&lt;!channel&gt; &amp; Co*',
    )
  })
})
