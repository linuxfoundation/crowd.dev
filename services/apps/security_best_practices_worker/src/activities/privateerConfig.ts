const GITHUB_OWNER = /^[A-Za-z0-9][A-Za-z0-9-]{0,38}$/
const GITHUB_REPO = /^[A-Za-z0-9._-]{1,100}$/

export interface IGithubRepo {
  owner: string
  repo: string
}

export interface IPrivateerConfigValues extends IGithubRepo {
  token: string
  writeDirectory: string
}

export function githubRepoFromUrl(repoUrl: string): IGithubRepo | null {
  const [owner, repo] = repoUrl.split('/').slice(-2)

  if (!owner || !GITHUB_OWNER.test(owner)) return null
  if (!repo || !GITHUB_REPO.test(repo) || repo === '.' || repo === '..') return null

  return { owner, repo }
}

export function renderPrivateerConfig(template: string, values: IPrivateerConfigValues): string {
  const placeholders: Record<string, string> = {
    $WRITE_DIRECTORY: values.writeDirectory,
    $REPO_OWNER: values.owner,
    $REPO_NAME: values.repo,
    $GITHUB_TOKEN: values.token,
  }

  return Object.entries(placeholders).reduce(
    (config, [placeholder, value]) => config.replaceAll(placeholder, () => value),
    template,
  )
}
