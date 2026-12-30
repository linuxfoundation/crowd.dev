import { describe, expect, it } from 'vitest'

import { ConnectorCodeError, ProviderContractError } from '../../http/errors'
import {
  formatGerritQueryDate,
  gerritChannel,
  gerritHostFromOrgUrl,
  parseGerritChannel,
  parseGerritTimestamp,
} from './channel'

describe('gerrit channel', () => {
  it.each([
    ['https://gerrit.example.org/r', 'gerrit.example.org/r'],
    ['http://gerrit.example.org/', 'gerrit.example.org'],
    ['https://review.example.org', 'review.example.org'],
  ])('reads the host of %s as %s', (orgUrl, host) => {
    expect(gerritHostFromOrgUrl(orgUrl)).toBe(host)
  })

  it('builds the channel from host and project and parses it back', () => {
    const channel = gerritChannel('gerrit.example.org/r', 'releng/builder')

    expect(channel).toBe('https://gerrit.example.org/r/q/project:releng/builder')
    expect(parseGerritChannel(channel)).toEqual({
      host: 'gerrit.example.org/r',
      project: 'releng/builder',
    })
  })

  it('refuses a channel of another shape', () => {
    expect(() => parseGerritChannel('https://gerrit.example.org/c/x/+/1')).toThrow(
      ConnectorCodeError,
    )
  })
})

describe('gerrit dates', () => {
  it.each([
    ['2026-12-01 10:00:00.123000000', '2026-12-01T10:00:00.123Z'],
    ['2026-12-01 10:00:00.000000000', '2026-12-01T10:00:00.000Z'],
    ['2026-12-01 23:59:59', '2026-12-01T23:59:59.000Z'],
  ])('reads %s as UTC', (raw, iso) => {
    expect(parseGerritTimestamp(raw)).toBe(iso)
  })

  it('refuses a timestamp of another shape', () => {
    expect(() => parseGerritTimestamp('2026-12-01T10:00:00Z')).toThrow(ProviderContractError)
  })

  it('formats a query date in UTC with an explicit offset', () => {
    expect(formatGerritQueryDate(new Date('2026-12-01T10:00:00.456Z'))).toBe(
      '2026-12-01 10:00:00 +0000',
    )
  })
})
