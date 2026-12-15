import { backfillRepublishedMavenPackages } from '@crowd/data-access-layer'
import { getServiceLogger } from '@crowd/logging'

import { getPackagesDb } from '../db'

// Backfill for linuxfoundation/lfx-cdp-insights-ops#1290. Safe to interrupt and re-run.

const log = getServiceLogger()

let shuttingDown = false

const shutdown = () => {
  if (shuttingDown) return
  shuttingDown = true
  log.info('Shutting down republished maven backfill (stopping after the current batch)...')
}

process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)

const DEFAULT_BATCH_SIZE = 1000
const DEFAULT_PAUSE_MS = 1000

function positiveIntEnv(name: string, fallback: number, allowZero = false): number {
  const raw = process.env[name]
  const value = raw === undefined ? fallback : Number(raw)
  if (!Number.isInteger(value) || value < 0 || (!allowZero && value === 0)) {
    log.error(
      { [name]: raw },
      `${name} must be a ${allowZero ? 'non-negative' : 'positive'} integer`,
    )
    process.exit(1)
  }
  return value
}

const main = async () => {
  const dryRun = process.argv.includes('--dry-run')
  const batchSize = positiveIntEnv('REPUBLISHED_MAVEN_BACKFILL_BATCH_SIZE', DEFAULT_BATCH_SIZE)
  const pauseMs = positiveIntEnv('REPUBLISHED_MAVEN_BACKFILL_PAUSE_MS', DEFAULT_PAUSE_MS, true)

  log.info({ dryRun, batchSize, pauseMs }, 'republished maven backfill starting...')

  const qx = await getPackagesDb()
  await qx.selectOne('SELECT 1')
  log.info('Connected to packages-db.')

  let afterId = 0
  let total = 0
  for (;;) {
    if (shuttingDown) {
      log.info('Shutdown requested — stopping after the current batch.')
      break
    }

    const { updated, lastId } = await backfillRepublishedMavenPackages(qx, {
      afterId,
      limit: batchSize,
      dryRun,
    })
    if (lastId === null) break

    total += updated
    afterId = lastId
    log.info({ afterId, updated, total, dryRun }, 'Backfill progress')

    if (pauseMs > 0) await new Promise((resolve) => setTimeout(resolve, pauseMs))
  }

  log.info({ total, dryRun }, 'republished maven backfill complete')
  process.exit(0)
}

main().catch((err) => {
  log.error({ err }, 'republished maven backfill fatal error')
  process.exit(1)
})
