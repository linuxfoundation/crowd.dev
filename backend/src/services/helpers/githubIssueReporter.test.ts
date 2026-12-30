import { beforeEach, describe, expect, it, vi } from 'vitest'

const authMock = vi.hoisted(() => vi.fn())
const createAppAuthMock = vi.hoisted(() => vi.fn(() => authMock))
const gqlMock = vi.hoisted(() => vi.fn())
const graphqlDefaultsMock = vi.hoisted(() => vi.fn(() => gqlMock))
const requestMock = vi.hoisted(() => vi.fn())

vi.mock('@octokit/auth-app', () => ({
  createAppAuth: createAppAuthMock,
}))

vi.mock('@octokit/graphql', () => ({
  graphql: {
    defaults: graphqlDefaultsMock,
  },
}))

vi.mock('@octokit/request', () => ({
  request: requestMock,
}))

vi.mock('@/conf', () => ({
  GITHUB_ISSUE_REPORTER_CONFIG: {
    appId: '123',
    privateKey: '-----BEGIN RSA PRIVATE KEY-----\nkey\n-----END RSA PRIVATE KEY-----',
    installationId: '456',
    repo: 'linuxfoundation/lfx-cdp-insights-ops',
    projectNumber: '30',
    projectTeam: 'Engineering',
    projectStatus: 'Backlog',
  },
}))

import { createInternalIssue } from './githubIssueReporter'

const log = { error: vi.fn() } as never

describe('createInternalIssue', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    authMock.mockResolvedValue({ token: 'test-token' })
    requestMock.mockImplementation(async (route: string) => {
      if (route.startsWith('POST /repos/')) {
        return {
          data: {
            html_url: 'https://github.com/linuxfoundation/lfx-cdp-insights-ops/issues/1',
            node_id: 'issue-node-1',
          },
        }
      }
      return { data: {} }
    })
  })

  it('resolves Team and Status on the first page with a single query even when more pages exist', async () => {
    gqlMock
      .mockResolvedValueOnce({
        organization: {
          projectV2: {
            id: 'proj-1',
            fields: {
              pageInfo: { hasNextPage: true, endCursor: 'cursor-1' },
              nodes: [
                { id: 'f-team', name: 'Team', options: [{ id: 'opt-eng', name: 'Engineering' }] },
                {
                  id: 'f-status',
                  name: 'Status',
                  options: [{ id: 'opt-backlog', name: 'Backlog' }],
                },
              ],
            },
          },
        },
      })
      .mockResolvedValueOnce({ addProjectV2ItemById: { item: { id: 'item-1' } } })
      .mockResolvedValue({})

    const issue = await createInternalIssue(log, 'Title', 'Body', ['data-issue'])

    expect(issue.html_url).toBe('https://github.com/linuxfoundation/lfx-cdp-insights-ops/issues/1')
    expect(gqlMock).toHaveBeenNthCalledWith(
      1,
      expect.stringContaining('fields(first: 50, after: $after)'),
      { owner: 'linuxfoundation', number: 30, after: undefined },
    )
    expect(gqlMock).toHaveBeenCalledTimes(4)
  })

  it('paginates project fields beyond the first 50 to resolve Team and Status', async () => {
    const fillerFields = Array.from({ length: 50 }, (_, i) => ({
      id: `filler-${i}`,
      name: `OtherField${i}`,
    }))

    gqlMock
      .mockResolvedValueOnce({
        organization: {
          projectV2: {
            id: 'proj-1',
            fields: {
              pageInfo: { hasNextPage: true, endCursor: 'cursor-50' },
              nodes: fillerFields,
            },
          },
        },
      })
      .mockResolvedValueOnce({
        organization: {
          projectV2: {
            id: 'proj-1',
            fields: {
              pageInfo: { hasNextPage: true, endCursor: 'cursor-52' },
              nodes: [
                { id: 'f-team', name: 'Team', options: [{ id: 'opt-eng', name: 'Engineering' }] },
                {
                  id: 'f-status',
                  name: 'Status',
                  options: [{ id: 'opt-backlog', name: 'Backlog' }],
                },
              ],
            },
          },
        },
      })
      .mockResolvedValueOnce({ addProjectV2ItemById: { item: { id: 'item-1' } } })
      .mockResolvedValue({})

    const issue = await createInternalIssue(log, 'Title', 'Body')

    expect(issue.node_id).toBe('issue-node-1')
    expect(gqlMock).toHaveBeenNthCalledWith(1, expect.any(String), {
      owner: 'linuxfoundation',
      number: 30,
      after: undefined,
    })
    expect(gqlMock).toHaveBeenNthCalledWith(2, expect.any(String), {
      owner: 'linuxfoundation',
      number: 30,
      after: 'cursor-50',
    })
    expect(gqlMock).toHaveBeenNthCalledWith(3, expect.stringContaining('addProjectV2ItemById'), {
      projectId: 'proj-1',
      contentId: 'issue-node-1',
    })
    expect(gqlMock).toHaveBeenNthCalledWith(
      4,
      expect.stringContaining('updateProjectV2ItemFieldValue'),
      { projectId: 'proj-1', itemId: 'item-1', fieldId: 'f-team', optionId: 'opt-eng' },
    )
    expect(gqlMock).toHaveBeenNthCalledWith(
      5,
      expect.stringContaining('updateProjectV2ItemFieldValue'),
      { projectId: 'proj-1', itemId: 'item-1', fieldId: 'f-status', optionId: 'opt-backlog' },
    )
    expect(gqlMock).toHaveBeenCalledTimes(5)
  })

  it('throws before creating an issue when a required field is still missing after all pages', async () => {
    gqlMock
      .mockResolvedValueOnce({
        organization: {
          projectV2: {
            id: 'proj-1',
            fields: {
              pageInfo: { hasNextPage: true, endCursor: 'cursor-1' },
              nodes: [
                {
                  id: 'f-status',
                  name: 'Status',
                  options: [{ id: 'opt-backlog', name: 'Backlog' }],
                },
              ],
            },
          },
        },
      })
      .mockResolvedValueOnce({
        organization: {
          projectV2: {
            id: 'proj-1',
            fields: {
              pageInfo: { hasNextPage: false, endCursor: null },
              nodes: [{ id: 'f-other', name: 'Priority' }],
            },
          },
        },
      })

    await expect(createInternalIssue(log, 'Title', 'Body')).rejects.toThrow(
      'Project field "Team" has no option "Engineering"',
    )
    expect(requestMock).not.toHaveBeenCalled()
  })

  it('throws when the project is not found', async () => {
    gqlMock.mockResolvedValueOnce({
      organization: {
        projectV2: null,
      },
    })

    await expect(createInternalIssue(log, 'Title', 'Body')).rejects.toThrow(
      'Project linuxfoundation#30 not found',
    )
    expect(requestMock).not.toHaveBeenCalled()
  })
})
