import { describe, expect, it } from 'vitest'

import { githubRepoFromUrl, renderPrivateerConfig } from './privateerConfig'

describe('githubRepoFromUrl', () => {
  it.each([
    ['https://github.com/linuxfoundation/crowd.dev', 'linuxfoundation', 'crowd.dev'],
    [
      'https://github.com/openwallet-foundation-labs/.github',
      'openwallet-foundation-labs',
      '.github',
    ],
    ['https://github.com/OpenCrMS/OpenCrMS', 'OpenCrMS', 'OpenCrMS'],
    ['https://github.com/a/repo_name-1', 'a', 'repo_name-1'],
  ])('reads owner and repo from %s', (url, owner, repo) => {
    expect(githubRepoFromUrl(url)).toEqual({ owner, repo })
  })

  it.each([
    'https://github.com/owner/repo;name',
    'https://github.com/owner/repo$(name)',
    'https://github.com/owner/repo|name',
    'https://github.com/owner/repo&name',
    "https://github.com/owner/re'po",
    'https://github.com/owner/re"po',
    'https://github.com/own`er/repo',
    'https://github.com/owner/re po',
    'https://github.com/-owner/repo',
    'https://github.com/owner/..',
    'https://github.com/owner/',
    'https://github.com',
  ])('returns null for %s', (url) => {
    expect(githubRepoFromUrl(url)).toBeNull()
  })
})

describe('renderPrivateerConfig', () => {
  const TEMPLATE = [
    'write-directory: $WRITE_DIRECTORY',
    'services:',
    '  $REPO_NAME:',
    '    vars:',
    '      owner: "$REPO_OWNER"',
    '      repo: "$REPO_NAME"',
    '      token: "$GITHUB_TOKEN"',
  ].join('\n')

  it('fills every placeholder', () => {
    expect(
      renderPrivateerConfig(TEMPLATE, {
        owner: 'linuxfoundation',
        repo: 'crowd.dev',
        token: 'ghp_example',
        writeDirectory: 'evaluation_results/run-1',
      }),
    ).toBe(
      [
        'write-directory: evaluation_results/run-1',
        'services:',
        '  crowd.dev:',
        '    vars:',
        '      owner: "linuxfoundation"',
        '      repo: "crowd.dev"',
        '      token: "ghp_example"',
      ].join('\n'),
    )
  })

  it('inserts values literally, including replacement patterns like $&', () => {
    const config = renderPrivateerConfig('token: "$GITHUB_TOKEN"', {
      owner: 'o',
      repo: 'r',
      token: 'a$&b$1c',
      writeDirectory: 'd',
    })

    expect(config).toBe('token: "a$&b$1c"')
  })
})
