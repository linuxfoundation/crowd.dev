import { describe, expect, it } from 'vitest'

import { countPackages, purlOf } from '../purls'
import { ParquetColumns } from '../s3'
import { LedgerRun, LfxTable } from '../types'
import { fakeObjectStore } from './fakes'
import { discoveredRun } from './fixtures'

function count(table: LfxTable, ...batches: ParquetColumns[]) {
  const run = discoveredRun(table, '2099-12-10', 'run-1')
  const store = fakeObjectStore()
  store.readParquetColumns = async function* () {
    yield* batches
  }
  return countPackages(store, run as unknown as LedgerRun)
}

describe('purlOf', () => {
  it('keeps lfxPurl as exported, with its qualifiers', () => {
    const purl = 'pkg:docker/acme/app?repository_url=ghcr.io'
    expect(purlOf(purl, 'acme/app')).toBe(purl)
  })

  it.each([[null], ['']])('falls back to the Docker repository when lfxPurl is %j', (lfxPurl) => {
    expect(purlOf(lfxPurl, 'acme/app')).toBe('pkg:docker/acme/app')
  })
})

describe('countPackages', () => {
  it('counts purls and downloads over all row groups', async () => {
    const counts = await count(
      'versions',
      {
        packageId: ['a', 'b'],
        lfxPurl: ['pkg:golang/example.com/a', null],
        lfxRepoDocker: [null, 'acme/b'],
        downloadsCount: [1, BigInt(2)],
      },
      {
        packageId: ['a'],
        lfxPurl: ['pkg:golang/example.com/a'],
        lfxRepoDocker: [null],
        downloadsCount: [4],
      },
    )
    expect(counts).toEqual({ purls: 2, downloadsCount: 7 })
  })

  it('adds the downloads of every row of a package', async () => {
    const counts = await count('versions', {
      packageId: ['a', 'a', 'b', 'b', 'b'],
      lfxPurl: ['pkg:npm/a', 'pkg:npm/a', null, null, null],
      lfxRepoDocker: [null, null, 'acme/b', 'acme/b', 'acme/b'],
      downloadsCount: [1, 1, 1, 2, 2],
    })
    expect(counts).toEqual({ purls: 2, downloadsCount: 7 })
  })

  it('has no download sum for downloaders', async () => {
    const counts = await count('downloaders', {
      packageId: ['a'],
      lfxPurl: ['pkg:npm/a'],
      lfxRepoDocker: [null],
    })
    expect(counts).toEqual({ purls: 1, downloadsCount: null })
  })

  it('rejects a purl that two packages share through the Docker fallback', async () => {
    await expect(
      count('downloaders', {
        packageId: ['a', 'b'],
        lfxPurl: ['pkg:docker/acme/app', null],
        lfxRepoDocker: [null, 'acme/app'],
      }),
    ).rejects.toThrow(
      'The file has more than one Scarf package for 1 purls, ' +
        'for example pkg:docker/acme/app: a and b',
    )
  })

  it('rejects a purl shared by two packages in neighbouring rows', async () => {
    await expect(
      count('downloaders', {
        packageId: ['a', 'a', 'b'],
        lfxPurl: ['pkg:npm/a', 'pkg:npm/a', 'pkg:npm/a'],
        lfxRepoDocker: [null, null, null],
      }),
    ).rejects.toThrow('more than one Scarf package for 1 purls, for example pkg:npm/a: a and b')
  })

  it.each([
    ['no purl and no Docker repository', null],
    ['a purl without a type', 'left-pad'],
  ])('rejects a package with %s', async (_, lfxPurl) => {
    await expect(
      count('downloaders', { packageId: ['a'], lfxPurl: [lfxPurl], lfxRepoDocker: [null] }),
    ).rejects.toThrow('Package a has no valid purl')
  })
})
