import { describe, expect, it, vi } from 'vitest'

import { RateLimitError } from '@crowd/types'

import { IProcessStreamContext } from '../../../types'
import {
  GitlabProjectListing,
  GitlabProjectNotReadableError,
  handleProjectListingError,
  isProjectFeatureDisabled,
} from './projectAccess'

function requestError(status: number, description: string) {
  return Object.assign(new Error(description), {
    cause: { description, response: new Response(null, { status }) },
  })
}

const ctx = {
  log: { debug: vi.fn(), warn: vi.fn(), error: vi.fn() },
} as unknown as IProcessStreamContext

function apiReturning(project: Record<string, unknown> | Error) {
  const show = vi.fn(async () => {
    if (project instanceof Error) throw project
    return project
  })
  return { api: { Projects: { show } } as never, show }
}

const run = (api: never, listing: GitlabProjectListing, error: unknown): Promise<void> =>
  handleProjectListingError(api, '42', listing, error, ctx)

describe('isProjectFeatureDisabled', () => {
  it('reads the access level first and the legacy flag second', () => {
    expect(isProjectFeatureDisabled({ issues_access_level: 'disabled' }, 'issues')).toBe(true)
    expect(isProjectFeatureDisabled({ merge_requests_enabled: false }, 'merge_requests')).toBe(true)
    expect(isProjectFeatureDisabled({ forking_access_level: 'disabled' }, 'forks')).toBe(true)
    expect(isProjectFeatureDisabled({ issues_access_level: 'enabled' }, 'issues')).toBe(false)
    expect(isProjectFeatureDisabled({ issues_access_level: 'disabled' }, 'stars')).toBe(false)
  })

  it('does not trust the per-user flag when the access level says the feature is on', () => {
    expect(
      isProjectFeatureDisabled({ issues_access_level: 'private', issues_enabled: false }, 'issues'),
    ).toBe(false)
  })
})

describe('handleProjectListingError', () => {
  it('returns when the feature is switched off on the project', async () => {
    const { api } = apiReturning({ issues_access_level: 'disabled' })

    await expect(run(api, 'issues', requestError(403, '403 Forbidden'))).resolves.toBeUndefined()
  })

  it('fails when the feature is on but the listing is forbidden', async () => {
    const { api } = apiReturning({ merge_requests_access_level: 'enabled' })

    await expect(
      run(api, 'merge_requests', requestError(403, '403 Forbidden')),
    ).rejects.toBeInstanceOf(GitlabProjectNotReadableError)
  })

  it('skips a project that no longer exists, with a warning', async () => {
    const { api } = apiReturning(requestError(404, '404 Project Not Found'))
    vi.mocked(ctx.log.warn).mockClear()

    await expect(
      run(api, 'stars', requestError(404, '404 Project Not Found')),
    ).resolves.toBeUndefined()
    expect(ctx.log.warn).toHaveBeenCalledTimes(1)
  })

  it('fails when the project exists but is hidden from the token', async () => {
    const { api } = apiReturning(requestError(403, '403 Forbidden'))

    await expect(
      run(api, 'stars', requestError(404, '404 Project Not Found')),
    ).rejects.toBeInstanceOf(GitlabProjectNotReadableError)
  })

  it('rethrows a rate limit without looking the project up', async () => {
    const { api, show } = apiReturning({})

    await expect(run(api, 'forks', requestError(429, 'Retry later'))).rejects.toBeInstanceOf(
      RateLimitError,
    )
    expect(show).not.toHaveBeenCalled()
  })

  it('rethrows other errors unchanged', async () => {
    const { api, show } = apiReturning({})
    const error = requestError(500, 'Internal Server Error')

    await expect(run(api, 'issues', error)).rejects.toBe(error)
    expect(show).not.toHaveBeenCalled()
  })
})
