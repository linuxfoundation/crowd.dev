import { parseArgs } from 'node:util'

import { getServiceLogger } from '@crowd/logging'

import { getPackagesDb } from '../db'
import {
  BackfillCounts,
  backfillManifestRepoLinks,
} from '../package-repos/backfillManifestRepoLinks'
import {
  MANIFEST_BACKFILL_ECOSYSTEMS,
  ManifestBackfillEcosystem,
  SignalFilter,
} from '../package-repos/manifestRepoRecompute'

const log = getServiceLogger()

let shuttingDown = false

const shutdown = () => {
  if (shuttingDown) return
  shuttingDown = true
  log.info('Shutting down manifest repo link backfill (stopping after the current batch)...')
}

process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)

const SIGNAL_FILTERS: SignalFilter[] = ['primary', 'secondary', 'all']

function fail(message: string): never {
  log.error(message)
  process.exit(1)
}

function nonNegativeInt(name: string, raw: string | undefined, fallback: number | null) {
  if (raw === undefined) return fallback
  const value = Number(raw)
  if (!Number.isInteger(value) || value < 0) fail(`--${name} must be a non-negative integer`)
  return value
}

function parseOptions() {
  const args = process.argv.slice(2)
  const { values } = parseArgs({
    args: args[0] === '--' ? args.slice(1) : args,
    options: {
      'dry-run': { type: 'boolean', default: false },
      ecosystem: { type: 'string' },
      signal: { type: 'string', default: 'secondary' },
      'batch-size': { type: 'string' },
      'pause-ms': { type: 'string' },
      limit: { type: 'string' },
      'after-id': { type: 'string' },
    },
  })

  const ecosystems = (values.ecosystem?.split(',') ?? [...MANIFEST_BACKFILL_ECOSYSTEMS]).map((e) =>
    e.trim(),
  )
  const unknown = ecosystems.filter(
    (e) => !(MANIFEST_BACKFILL_ECOSYSTEMS as readonly string[]).includes(e),
  )
  if (unknown.length > 0) fail(`unknown --ecosystem: ${unknown.join(', ')}`)

  const signal = values.signal as SignalFilter
  if (!SIGNAL_FILTERS.includes(signal)) fail(`--signal must be one of ${SIGNAL_FILTERS.join(', ')}`)

  const afterId = nonNegativeInt('after-id', values['after-id'], 0)
  if (afterId !== 0 && ecosystems.length !== 1) fail('--after-id needs exactly one --ecosystem')

  const batchSize = nonNegativeInt('batch-size', values['batch-size'], 500)
  if (!batchSize) fail('--batch-size must be positive')

  return {
    dryRun: values['dry-run'] ?? false,
    ecosystems: ecosystems as ManifestBackfillEcosystem[],
    signal,
    batchSize,
    pauseMs: nonNegativeInt('pause-ms', values['pause-ms'], 2000) ?? 2000,
    limit: nonNegativeInt('limit', values.limit, null),
    afterId: String(afterId),
  }
}

const main = async () => {
  const options = parseOptions()
  log.info(options, 'manifest repo link backfill starting...')

  const qx = await getPackagesDb()
  await qx.selectOne('SELECT 1')

  const totals: BackfillCounts = {}
  for (const ecosystem of options.ecosystems) {
    if (shuttingDown) break
    const { counts, afterId } = await backfillManifestRepoLinks(qx, {
      ...options,
      ecosystem,
      isShuttingDown: () => shuttingDown,
    })
    Object.assign(totals, counts)
    log.info(
      { ecosystem, afterId, interrupted: shuttingDown, ...counts },
      'ecosystem pass finished (resume with --ecosystem and --after-id)',
    )
  }

  log.info(
    { dryRun: options.dryRun, signal: options.signal, ...totals },
    'manifest repo link backfill complete',
  )
  process.exit(0)
}

main().catch((err) => {
  log.error({ err }, 'manifest repo link backfill fatal error')
  process.exit(1)
})
