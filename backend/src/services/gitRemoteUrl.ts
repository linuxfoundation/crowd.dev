const ALLOWED_GIT_REMOTE_PROTOCOLS = new Set(['https:', 'http:', 'git:'])

function parseUrl(value: string): URL | null {
  try {
    return new URL(value)
  } catch {
    return null
  }
}

export function isSupportedGitRemoteUrl(remote: string): boolean {
  if (remote !== remote.trim()) return false

  const url = parseUrl(remote)
  return !!url && ALLOWED_GIT_REMOTE_PROTOCOLS.has(url.protocol) && url.hostname !== ''
}
