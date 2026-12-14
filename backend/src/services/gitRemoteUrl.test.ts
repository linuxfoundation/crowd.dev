import { describe, expect, it } from 'vitest'

import { isSupportedGitRemoteUrl } from './gitRemoteUrl'

describe('isSupportedGitRemoteUrl', () => {
  it.each([
    'https://github.com/linuxfoundation/crowd.dev',
    'http://gerrit.example.org/r/project',
    'git://git.ghostscript.com/mupdf',
  ])('accepts %s', (remote) => {
    expect(isSupportedGitRemoteUrl(remote)).toBe(true)
  })

  it.each([
    '--option=value',
    '-x',
    '/srv/repos/project',
    'file:///srv/repos/project',
    'ssh://git@example.org/project',
    'ext::anything',
    'https://',
    'https:example.org/org/repo',
    'https:///example.org/org/repo',
    'https:\\\\example.org\\org\\repo',
    'https://[broken/org/repo',
    'https://example.org\\@/org/repo',
    'https://example.org/org\\repo',
    'https://example.org/org/re po',
    ' https://github.com/linuxfoundation/crowd.dev',
    'https://github.com/linuxfoundation/crowd.dev\n',
    '',
  ])('rejects %j', (remote) => {
    expect(isSupportedGitRemoteUrl(remote)).toBe(false)
  })
})
