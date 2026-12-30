import {
  gerritChannel,
  gerritHostFromOrgUrl,
} from '@crowd/connectors/src/connectors/gerrit/channel'

export const GERRIT_SYNC_NAMES = ['changesets', 'changeset-comments'] as const

const INITIAL_LOOKBACK_MS = 2 * 24 * 60 * 60 * 1000

export interface GerritSettings {
  remote?: { orgURL?: string; repoNames?: string[] }
}

export interface GerritUnitKey {
  id: string
  channelId: string
  syncName: string
  status: string
}

export interface GerritUnitPlan {
  create: { channelId: string; syncName: string }[]
  revive: string[]
  decommission: string[]
}

function isRepoName(value: unknown): boolean {
  return typeof value === 'string' && value.length > 0
}

export function gerritWantedChannels(settings: GerritSettings): string[] {
  const orgURL = settings.remote?.orgURL
  const repoNames = settings.remote?.repoNames
  if (
    !orgURL ||
    !Array.isArray(repoNames) ||
    repoNames.length === 0 ||
    !repoNames.every(isRepoName)
  ) {
    throw new Error('gerrit integration settings need remote.orgURL and remote.repoNames')
  }
  const host = gerritHostFromOrgUrl(orgURL)
  return [...new Set(repoNames)].map((repoName) => gerritChannel(host, repoName))
}

export function planGerritUnits(wanted: string[], existing: GerritUnitKey[]): GerritUnitPlan {
  const wantedChannels = new Set(wanted)
  const existingByKey = new Map(
    existing.map((unit) => [`${unit.channelId}\n${unit.syncName}`, unit]),
  )

  const create: GerritUnitPlan['create'] = []
  const revive: string[] = []
  for (const channelId of wantedChannels) {
    for (const syncName of GERRIT_SYNC_NAMES) {
      const unit = existingByKey.get(`${channelId}\n${syncName}`)
      if (!unit) {
        create.push({ channelId, syncName })
      } else if (unit.status === 'decommissioned') {
        revive.push(unit.id)
      }
    }
  }

  const decommission = [
    ...new Set(
      existing
        .filter((unit) => unit.status !== 'decommissioned' && !wantedChannels.has(unit.channelId))
        .map((unit) => unit.channelId),
    ),
  ]

  return { create, revive, decommission }
}

export function gerritInitialWatermark(now: Date): { updatedAfter: string } {
  return { updatedAfter: new Date(now.getTime() - INITIAL_LOOKBACK_MS).toISOString() }
}

export function diffGerritRepoNames(
  settingsRepoNames: string[],
  nangoRepoNames: string[],
): { onlyInSettings: string[]; onlyInNango: string[] } {
  const settings = new Set(settingsRepoNames)
  const nango = new Set(nangoRepoNames)
  return {
    onlyInSettings: [...settings].filter((name) => !nango.has(name)),
    onlyInNango: [...nango].filter((name) => !settings.has(name)),
  }
}
