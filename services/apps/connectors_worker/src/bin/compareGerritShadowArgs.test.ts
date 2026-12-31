import { describe, expect, it } from 'vitest'

import { parseCompareGerritShadowArgs } from './compareGerritShadowArgs'

const valid = [
  '--integration',
  'int-gerrit',
  '--sync',
  'changeset-comments',
  '--from',
  '2027-01-04T00:00:00Z',
  '--to',
  '2027-01-10T00:00:00Z',
]

function withFlag(flag: string, value: string | undefined): string[] {
  const argv = [...valid]
  const index = argv.indexOf(flag)
  if (value === undefined) {
    argv.splice(index, 2)
  } else {
    argv[index + 1] = value
  }
  return argv
}

describe('parseCompareGerritShadowArgs', () => {
  it('maps the sync to its nango model and skips a bare --', () => {
    expect(parseCompareGerritShadowArgs(['--', ...valid])).toEqual({
      integrationId: 'int-gerrit',
      sync: 'changeset-comments',
      model: 'ChangeComment',
      from: new Date('2027-01-04T00:00:00Z'),
      to: new Date('2027-01-10T00:00:00Z'),
    })
  })

  it('rejects a missing flag, a flag without value, an unknown sync, a bad date and an empty window', () => {
    expect(() => parseCompareGerritShadowArgs(withFlag('--integration', undefined))).toThrow(
      '--integration is required',
    )
    expect(() => parseCompareGerritShadowArgs([...valid, '--dry-run'])).toThrow(
      'unexpected argument: --dry-run',
    )
    expect(() => parseCompareGerritShadowArgs(withFlag('--sync', 'patchsets'))).toThrow(
      '--sync must be one of changesets, changeset-comments',
    )
    expect(() => parseCompareGerritShadowArgs(withFlag('--from', 'yesterday'))).toThrow(
      '--from is not a valid ISO date',
    )
    expect(() => parseCompareGerritShadowArgs(withFlag('--to', '2027-01-04T00:00:00Z'))).toThrow(
      '--from must be earlier than --to',
    )
  })
})
