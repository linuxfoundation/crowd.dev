const SUPPORTED_GIT_REMOTE = /^(?:https?|git):\/\/[^/\\?#\s]/i
const ALLOWED_GIT_REMOTE_PROTOCOLS = new Set(['https:', 'http:', 'git:'])

function parseUrl(value: string): URL | null {
  try {
    return new URL(value)
  } catch {
    return null
  }
}

export function isSupportedGitRemoteUrl(remote: string): boolean {
  if (remote !== remote.trim() || !SUPPORTED_GIT_REMOTE.test(remote)) return false

  const url = parseUrl(remote)
  return !!url && ALLOWED_GIT_REMOTE_PROTOCOLS.has(url.protocol) && url.hostname !== ''
}
