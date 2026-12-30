import { ConnectorCodeError, ProviderContractError } from '../../http/errors'

const CHANNEL_PATTERN = /^https:\/\/(.+?)\/q\/project:(.+)$/
const TIMESTAMP_PATTERN = /^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?$/

export function gerritHostFromOrgUrl(orgUrl: string): string {
  return orgUrl.replace(/^https?:\/\//, '').replace(/\/$/, '')
}

export function gerritChannel(host: string, project: string): string {
  return `https://${host}/q/project:${project}`
}

export function parseGerritChannel(channel: string): { host: string; project: string } {
  const match = CHANNEL_PATTERN.exec(channel)
  if (!match) {
    throw new ConnectorCodeError(`not a gerrit channel: ${channel}`)
  }
  return { host: match[1], project: match[2] }
}

export function parseGerritTimestamp(raw: string): string {
  const match = TIMESTAMP_PATTERN.exec(raw)
  const milliseconds = (match?.[3] ?? '').padEnd(3, '0').slice(0, 3)
  const iso = match && `${match[1]}T${match[2]}.${milliseconds}Z`
  if (!iso || Number.isNaN(Date.parse(iso))) {
    throw new ProviderContractError(`not a gerrit timestamp: ${raw}`)
  }
  return iso
}

export function formatGerritQueryDate(date: Date): string {
  return `${date.toISOString().slice(0, 19).replace('T', ' ')} +0000`
}
