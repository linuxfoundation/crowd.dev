import type { GerritNangoModel } from '../gerritShadowCompare'

const NANGO_MODEL_BY_SYNC: Record<string, GerritNangoModel> = {
  changesets: 'Changeset',
  'changeset-comments': 'ChangeComment',
}

export interface CompareGerritShadowArgs {
  integrationId: string
  sync: string
  model: GerritNangoModel
  from: Date
  to: Date
}

function readFlags(argv: string[]): Map<string, string> {
  const flags = new Map<string, string>()
  for (let i = 0; i < argv.length; i += 2) {
    const [flag, value] = [argv[i], argv[i + 1]]
    if (!flag.startsWith('--') || value === undefined || value.startsWith('--')) {
      throw new Error(`unexpected argument: ${flag}`)
    }
    flags.set(flag.slice(2), value)
  }
  return flags
}

function requireFlag(flags: Map<string, string>, name: string): string {
  const value = flags.get(name)
  if (!value) {
    throw new Error(`--${name} is required`)
  }
  return value
}

function parseDateFlag(flags: Map<string, string>, name: string): Date {
  const date = new Date(requireFlag(flags, name))
  if (Number.isNaN(date.getTime())) {
    throw new Error(`--${name} is not a valid ISO date`)
  }
  return date
}

export function parseCompareGerritShadowArgs(rawArgv: string[]): CompareGerritShadowArgs {
  const flags = readFlags(rawArgv.filter((arg) => arg !== '--'))
  const sync = requireFlag(flags, 'sync')
  const model = NANGO_MODEL_BY_SYNC[sync]
  if (!model) {
    throw new Error(`--sync must be one of ${Object.keys(NANGO_MODEL_BY_SYNC).join(', ')}`)
  }
  const from = parseDateFlag(flags, 'from')
  const to = parseDateFlag(flags, 'to')
  if (from >= to) {
    throw new Error('--from must be earlier than --to')
  }
  return { integrationId: requireFlag(flags, 'integration'), sync, model, from, to }
}
