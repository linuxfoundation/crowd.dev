import { describe, expect, it } from 'vitest'

import {
  ownershipEvidenceFor,
  planManifestRepoLink,
  recomputeManifestRepo,
} from '../manifestRepoRecompute'

const stored = (overrides: {
  declaredRepositoryUrl?: string | null
  homepage?: string | null
  repositoryUrl?: string | null
}) => ({ declaredRepositoryUrl: null, homepage: null, repositoryUrl: null, ...overrides })

describe('recomputeManifestRepo', () => {
  describe('registry ecosystems', () => {
    it('resolves the declared URL as primary', () => {
      expect(
        recomputeManifestRepo(
          'npm',
          stored({
            declaredRepositoryUrl: 'git+https://github.com/Babel/Babel.git',
            homepage: 'https://github.com/other/repo',
          }),
        ),
      ).toEqual({
        url: 'https://github.com/babel/babel',
        host: 'github',
        owner: 'babel',
        signal: 'primary',
      })
    })

    it('falls back to a GitHub homepage as secondary', () => {
      expect(
        recomputeManifestRepo('rubygems', stored({ homepage: 'https://github.com/rails/rails' })),
      ).toEqual({
        url: 'https://github.com/rails/rails',
        host: 'github',
        owner: 'rails',
        signal: 'secondary',
      })
    })

    it('falls back to the homepage when the declared URL does not canonicalize', () => {
      expect(
        recomputeManifestRepo(
          'nuget',
          stored({
            declaredRepositoryUrl: 'https://www.example.com',
            homepage: 'https://github.com/dotnet/runtime/tree/main/src',
          }),
        )?.url,
      ).toBe('https://github.com/dotnet/runtime')
    })

    it('keeps an unrecognized host when it is the declared URL', () => {
      expect(
        recomputeManifestRepo(
          'cargo',
          stored({ declaredRepositoryUrl: 'https://git.sr.ht/~user/project' }),
        ),
      ).toMatchObject({ host: 'other', owner: null, signal: 'primary' })
    })

    it('rejects a homepage on an unrecognized host', () => {
      expect(
        recomputeManifestRepo('pypi', stored({ homepage: 'https://docs.example.com/guide/start' })),
      ).toBeNull()
    })
  })

  describe('maven', () => {
    it('normalizes the declared SCM URL as primary', () => {
      expect(
        recomputeManifestRepo(
          'maven',
          stored({ declaredRepositoryUrl: 'scm:git:git@github.com:apache/commons-lang.git' }),
        ),
      ).toMatchObject({ host: 'github', owner: 'apache', signal: 'primary' })
    })

    it('falls back to a GitHub homepage as secondary', () => {
      expect(
        recomputeManifestRepo(
          'maven',
          stored({
            declaredRepositoryUrl: 'https://www.example.com',
            homepage: 'https://github.com/square/okhttp',
          }),
        ),
      ).toEqual({
        url: 'https://github.com/square/okhttp',
        host: 'github',
        owner: 'square',
        signal: 'secondary',
      })
    })
  })
})

describe('planManifestRepoLink', () => {
  const githubHomepage = stored({ homepage: 'https://github.com/foo/bar' })

  it('links a secondary repo under the secondary filter', () => {
    expect(planManifestRepoLink('npm', githubHomepage, 'secondary')).toMatchObject({
      action: 'link',
      repo: { url: 'https://github.com/foo/bar', signal: 'secondary' },
    })
  })

  it('skips a primary repo under the secondary filter', () => {
    expect(
      planManifestRepoLink(
        'npm',
        stored({ declaredRepositoryUrl: 'https://github.com/foo/bar' }),
        'secondary',
      ),
    ).toMatchObject({ action: 'skip', reason: 'signal_filtered' })
  })

  it('links either signal under the all filter', () => {
    expect(
      planManifestRepoLink(
        'npm',
        stored({ declaredRepositoryUrl: 'https://github.com/foo/bar' }),
        'all',
      ),
    ).toMatchObject({ action: 'link', repo: { signal: 'primary' } })
  })

  it('reports a homepage rejected by the host gate', () => {
    expect(
      planManifestRepoLink(
        'npm',
        stored({ homepage: 'https://docs.example.com/guide/start' }),
        'all',
      ),
    ).toEqual({ action: 'skip', reason: 'host_gate_rejected' })
  })

  it('reports an owner-only homepage as unresolved', () => {
    expect(
      planManifestRepoLink('rubygems', stored({ homepage: 'https://github.com/rails' }), 'all'),
    ).toEqual({ action: 'skip', reason: 'unresolved' })
  })

  it('skips a package whose stored repository_url points elsewhere', () => {
    expect(
      planManifestRepoLink(
        'npm',
        { ...githubHomepage, repositoryUrl: 'https://github.com/other/repo' },
        'all',
      ),
    ).toMatchObject({ action: 'skip', reason: 'repository_url_mismatch' })
  })

  it('links a package whose stored repository_url already matches', () => {
    expect(
      planManifestRepoLink(
        'npm',
        { ...githubHomepage, repositoryUrl: 'https://github.com/foo/bar' },
        'all',
      ),
    ).toMatchObject({ action: 'link' })
  })
})

describe('ownershipEvidenceFor', () => {
  const maintainers = [
    { username: 'alice', role: 'maintainer' },
    { username: 'bob', role: 'author' },
  ]

  it('uses the namespace and maintainer-role usernames for npm', () => {
    expect(ownershipEvidenceFor('npm', '@scope', maintainers)).toEqual({
      namespace: '@scope',
      maintainers: ['alice'],
    })
  })

  it('uses only the namespace for maven', () => {
    expect(ownershipEvidenceFor('maven', 'org.foo', maintainers)).toEqual({ namespace: 'org.foo' })
  })

  it('uses every username without a namespace for nuget', () => {
    expect(ownershipEvidenceFor('nuget', 'ignored', maintainers)).toEqual({
      maintainers: ['alice', 'bob'],
    })
  })

  it('passes no evidence for rubygems', () => {
    expect(ownershipEvidenceFor('rubygems', null, maintainers)).toEqual({})
  })
})
