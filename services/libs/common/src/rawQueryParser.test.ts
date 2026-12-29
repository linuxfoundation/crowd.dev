import { describe, expect, it } from 'vitest'

import { MemberAttributeType } from '@crowd/types'

import { BadRequestError } from './errors/http'
import { RawQueryParser } from './rawQueryParser'

const parse = (key: string, params: Record<string, unknown> = {}) =>
  RawQueryParser.parseFilters(
    { [key]: { eq: 'Engineer' } },
    new Map(),
    [
      {
        property: 'attributes',
        column: 'm.attributes',
        attributeInfos: [{ name: 'jobTitle', type: MemberAttributeType.STRING }],
      },
    ],
    params,
    { pgPromiseFormat: true },
  )

describe('RawQueryParser attribute paths', () => {
  it('builds the nested column and a named parameter from an attribute path', () => {
    const params = {}

    expect(parse('attributes.jobTitle.default', params)).toBe(
      `((m.attributes -> 'jobTitle' ->> 'default') = $(attributes_jobTitle_default_1))`,
    )
    expect(params).toEqual({ attributes_jobTitle_default_1: 'Engineer' })
  })

  it.each([
    "attributes.jobTitle.o'default",
    'attributes.jobTitle.my default',
    'attributes.jobTitle.',
  ])('rejects an attribute path part with characters outside the allowed set: %s', (key) => {
    expect(() => parse(key)).toThrow(BadRequestError)
  })
})
