import { canonicalizeGithubRepoUrl, githubRepoPath } from '../githubRepoUrl'
import {
  assertAuthenticated,
  assertNotRateLimited,
  doFetch,
  rateLimitResetMs,
  readJson,
} from './githubHttp'
import {
  GithubCommitAuthor,
  GithubPublicClientError,
  IGithubAccountProfile,
  IPublicOrgRepos,
  IPublicRepoMetrics,
  IPublicRepoReadme,
} from './types'

const GITHUB_API_URL = 'https://api.github.com'
const DEFAULT_README_MAX_CHARS = 8_000

const METRICS_QUERY = `
  query($owner: String!, $name: String!) {
    repository(owner: $owner, name: $name) {
      description
      primaryLanguage { name }
      stargazerCount
      forkCount
      pushedAt
      createdAt
      isArchived
      isFork
      parent { nameWithOwner }
      hasIssuesEnabled
      openIssues: issues(states: OPEN) { totalCount }
      closedIssues: issues(states: CLOSED) { totalCount }
      openPullRequests: pullRequests(states: OPEN) { totalCount }
      closedPullRequests: pullRequests(states: [CLOSED, MERGED]) { totalCount }
    }
  }
`

interface MetricsGraphqlResponse {
  data?: {
    repository: {
      description: string | null
      primaryLanguage: { name: string } | null
      stargazerCount: number
      forkCount: number
      pushedAt: string | null
      createdAt: string
      isArchived: boolean
      isFork: boolean
      parent: { nameWithOwner: string } | null
      hasIssuesEnabled: boolean
      openIssues: { totalCount: number }
      closedIssues: { totalCount: number }
      openPullRequests: { totalCount: number }
      closedPullRequests: { totalCount: number }
    } | null
  }
  errors?: Array<{ type?: string; message?: string }>
}

export function getGithubToken(): string {
  const token = process.env.CROWD_PROJECT_EVALUATION_GITHUB_TOKEN

  if (!token) {
    throw new GithubPublicClientError(
      'CONFIG',
      'Missing CROWD_PROJECT_EVALUATION_GITHUB_TOKEN configuration',
    )
  }

  return token
}

export function parseGithubUrl(url: string): { owner: string; name: string } {
  const path = githubRepoPath(url)
  if (!path) {
    throw new GithubPublicClientError('NOT_FOUND', `Cannot parse GitHub URL: ${url}`)
  }
  const [owner, name] = path.split('/')
  return { owner, name }
}

export async function fetchPublicRepoMetrics(
  repoUrl: string,
  token: string,
  signal?: AbortSignal,
): Promise<IPublicRepoMetrics> {
  const { owner, name } = parseGithubUrl(repoUrl)

  const url = `${GITHUB_API_URL}/graphql`
  const response = await doFetch(url, {
    method: 'POST',
    headers: {
      Authorization: `bearer ${token}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ query: METRICS_QUERY, variables: { owner, name } }),
    signal,
  })

  assertAuthenticated(response, repoUrl)
  await assertNotRateLimited(response, `fetching metrics for ${repoUrl}`)

  if (response.status === 404) {
    throw new GithubPublicClientError('NOT_FOUND', `Repository not found: ${repoUrl}`)
  }

  if (!response.ok) {
    throw new GithubPublicClientError(
      'TRANSIENT',
      `GitHub returned HTTP ${response.status} fetching metrics for ${repoUrl}`,
    )
  }

  const json = await readJson<MetricsGraphqlResponse>(response, url)

  if (json.errors?.length) {
    const err = json.errors[0]
    if (err.type === 'RATE_LIMITED' || err.message?.toLowerCase().includes('rate limit')) {
      throw new GithubPublicClientError(
        'RATE_LIMIT',
        `RATE_LIMITED fetching metrics for ${repoUrl}`,
        rateLimitResetMs(response.headers),
      )
    }
    if (err.type === 'NOT_FOUND') {
      throw new GithubPublicClientError('NOT_FOUND', `Repository not found: ${repoUrl}`)
    }
    throw new GithubPublicClientError(
      'TRANSIENT',
      `GraphQL error fetching metrics for ${repoUrl}: ${err.message ?? err.type}`,
    )
  }

  const repo = json.data?.repository
  if (!repo) {
    throw new GithubPublicClientError('NOT_FOUND', `Repository not found: ${repoUrl}`)
  }

  return {
    description: repo.description,
    primaryLanguage: repo.primaryLanguage?.name ?? null,
    stars: repo.stargazerCount,
    forks: repo.forkCount,
    openIssues: repo.openIssues.totalCount,
    closedIssues: repo.closedIssues.totalCount,
    hasIssuesEnabled: repo.hasIssuesEnabled,
    openPullRequests: repo.openPullRequests.totalCount,
    closedPullRequests: repo.closedPullRequests.totalCount,
    pushedAt: repo.pushedAt,
    createdAt: repo.createdAt,
    isArchived: repo.isArchived,
    isFork: repo.isFork,
    parentFullName: repo.parent?.nameWithOwner ?? null,
  }
}

interface IRepoItem {
  private: boolean
}

async function getGithubJson<T>(
  url: string,
  token: string,
  what: string,
  signal?: AbortSignal,
): Promise<T | null> {
  const response = await doFetch(url, {
    headers: { Authorization: `bearer ${token}`, Accept: 'application/vnd.github+json' },
    signal,
  })

  assertAuthenticated(response, url)
  await assertNotRateLimited(response, what)

  if (response.status === 404) {
    return null
  }
  if (!response.ok) {
    throw new GithubPublicClientError(
      'TRANSIENT',
      `GitHub returned HTTP ${response.status} ${what}`,
    )
  }

  return readJson<T>(response, url)
}

export async function isPublicGithubRepo(
  repoUrl: string,
  token: string,
  signal?: AbortSignal,
): Promise<boolean> {
  const { owner, name } = parseGithubUrl(repoUrl)
  const url = `${GITHUB_API_URL}/repos/${encodeURIComponent(owner)}/${encodeURIComponent(name)}`
  const item = await getGithubJson<IRepoItem>(url, token, `checking ${repoUrl}`, signal)
  return item !== null && !item.private
}

interface IAccountItem {
  id: number
  login: string
  type: string
  public_repos: number
}

export async function fetchGithubAccountProfile(
  login: string,
  token: string,
  signal?: AbortSignal,
): Promise<IGithubAccountProfile | null> {
  const url = `${GITHUB_API_URL}/users/${encodeURIComponent(login)}`
  const item = await getGithubJson<IAccountItem>(url, token, `looking up account ${login}`, signal)
  if (item === null) {
    return null
  }
  return {
    id: item.id,
    login: item.login,
    isOrganization: item.type === 'Organization',
    publicRepos: item.public_repos,
  }
}

interface IOrgRepoListItem {
  name: string
  archived: boolean
  fork: boolean
}

const ORG_REPOS_PAGE_SIZE = 100

export async function fetchPublicOrgRepos(
  owner: string,
  token: string,
  limit: number,
  pageTimeoutMs?: number,
  { includeArchived = false }: { includeArchived?: boolean } = {},
): Promise<IPublicOrgRepos> {
  const repoUrls: string[] = []
  for (let page = 1; ; page++) {
    const url = `${GITHUB_API_URL}/orgs/${encodeURIComponent(owner)}/repos?type=public&per_page=${ORG_REPOS_PAGE_SIZE}&page=${page}`
    const items = await getGithubJson<IOrgRepoListItem[]>(
      url,
      token,
      `listing repositories of ${owner}`,
      pageTimeoutMs === undefined ? undefined : AbortSignal.timeout(pageTimeoutMs),
    )
    if (items === null) {
      throw new GithubPublicClientError('NOT_FOUND', `GitHub organization not found: ${owner}`)
    }
    for (const item of items) {
      if (item.fork || (item.archived && !includeArchived)) {
        continue
      }
      const repoUrl = canonicalizeGithubRepoUrl(`https://github.com/${owner}/${item.name}`)
      if (!repoUrl) {
        continue
      }
      if (repoUrls.length === limit) {
        return { repoUrls, exceededLimit: true }
      }
      repoUrls.push(repoUrl)
    }
    if (items.length < ORG_REPOS_PAGE_SIZE) {
      return { repoUrls, exceededLimit: false }
    }
  }
}

interface ICommitItem {
  author: { id: number; node_id: string; login: string; type: string } | null
}

const COMMIT_NOT_FOUND_STATUSES = new Set([404, 409, 422, 451])

export async function fetchCommitAuthor(
  repoUrl: string,
  sha: string,
  token: string,
): Promise<GithubCommitAuthor> {
  const repoPath = githubRepoPath(repoUrl)
  if (!repoPath) {
    return { status: 'commit-not-found' }
  }

  const url = `${GITHUB_API_URL}/repos/${repoPath}/commits/${encodeURIComponent(sha)}`
  const what = `looking up commit ${sha} in ${repoUrl}`
  const response = await doFetch(url, {
    headers: { Authorization: `bearer ${token}`, Accept: 'application/vnd.github+json' },
  })

  assertAuthenticated(response, url)
  try {
    await assertNotRateLimited(response, what)
  } catch (err) {
    if (err instanceof GithubPublicClientError && err.kind === 'ACCESS_DENIED') {
      return { status: 'repo-inaccessible' }
    }
    throw err
  }
  if (COMMIT_NOT_FOUND_STATUSES.has(response.status)) {
    return { status: 'commit-not-found' }
  }
  if (!response.ok) {
    throw new GithubPublicClientError(
      'TRANSIENT',
      `GitHub returned HTTP ${response.status} ${what}`,
    )
  }

  const { author } = await readJson<ICommitItem>(response, url)
  if (!author?.login) {
    return { status: 'no-github-account' }
  }

  const account = { id: String(author.id), nodeId: author.node_id, login: author.login }
  return { status: author.type === 'Bot' ? 'bot-account' : 'found', account }
}

export async function fetchPublicRepoReadme(
  repoUrl: string,
  token: string,
  maxChars: number = DEFAULT_README_MAX_CHARS,
): Promise<IPublicRepoReadme | null> {
  const { owner, name } = parseGithubUrl(repoUrl)

  const response = await doFetch(`${GITHUB_API_URL}/repos/${owner}/${name}/readme`, {
    headers: {
      Authorization: `bearer ${token}`,
      Accept: 'application/vnd.github.raw+json',
    },
  })

  assertAuthenticated(response, repoUrl)

  if (response.status === 404) {
    return null
  }

  await assertNotRateLimited(response, `fetching README for ${repoUrl}`)

  if (!response.ok) {
    throw new GithubPublicClientError(
      'TRANSIENT',
      `GitHub returned HTTP ${response.status} fetching README for ${repoUrl}`,
    )
  }

  const content = await response.text()

  return {
    content: content.length > maxChars ? content.slice(0, maxChars) : content,
    truncated: content.length > maxChars,
  }
}
