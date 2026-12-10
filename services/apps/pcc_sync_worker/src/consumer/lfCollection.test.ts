import { describe, expect, it } from 'vitest'

import { readLfCollectionId } from './lfCollection'

const LF_COLLECTION_ID = '0b1f3c5e-7a9d-4c2e-8f10-2a4b6c8d0e1f'

describe('readLfCollectionId', () => {
  it('reads the id of the Linux Foundation collection', () => {
    expect(readLfCollectionId({ PCC_LF_COLLECTION_ID: LF_COLLECTION_ID })).toBe(LF_COLLECTION_ID)
  })

  it('ignores the spaces around the id', () => {
    expect(readLfCollectionId({ PCC_LF_COLLECTION_ID: ` ${LF_COLLECTION_ID}\n` })).toBe(
      LF_COLLECTION_ID,
    )
  })

  it.each([
    ['is not set', {}],
    ['is empty', { PCC_LF_COLLECTION_ID: '' }],
    ['is not a uuid', { PCC_LF_COLLECTION_ID: 'linux-foundation' }],
  ])('is null when the variable %s', (_case, env) => {
    expect(readLfCollectionId(env)).toBeNull()
  })
})
