import {
  type IShadowRecord,
  getShadowRecordsInWindow,
  listSyncUnitKeysForIntegration,
} from '@crowd/data-access-layer/src/connectors'
import { READ_DB_CONFIG, getDbConnection } from '@crowd/data-access-layer/src/database'
import { fetchIntegrationById } from '@crowd/data-access-layer/src/integrations'
import { type QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getServiceLogger } from '@crowd/logging'
import { initNangoCloudClient } from '@crowd/nango'
import { PlatformType } from '@crowd/types'

import {
  COMPARISON_EDGE_MARGIN_MS,
  type UnitShadowRecords,
  earliestComparableWindowStart,
  fetchNangoGerritRecords,
  keepPairsInWindow,
  mergeUnitShadowRecords,
  stripGerritSnapshotFields,
  summarizeGerritComparison,
  summarizeGerritComparisonByType,
} from '../gerritShadowCompare'
import { type IDiffableRecord, diffShadowAgainstNango } from '../shadowDiff'
import {
  type CompareGerritShadowArgs,
  parseCompareGerritShadowArgs,
} from './compareGerritShadowArgs'

const log = getServiceLogger()

const USAGE =
  'Usage: compare-gerrit-shadow --integration <id> --sync changesets|changeset-comments --from <ISO> --to <ISO>'

function countByType(records: { type: string }[]): Record<string, number> {
  const counts: Record<string, number> = {}
  for (const { type } of records) {
    counts[type] = (counts[type] ?? 0) + 1
  }
  return counts
}

function toDiffableShadowRecord(record: IShadowRecord): IDiffableRecord {
  return { sourceId: record.sourceId, type: record.type, data: record.data }
}

async function readShadowRecords(
  qx: QueryExecutor,
  unitIds: string[],
  from: Date,
  to: Date,
): Promise<IDiffableRecord[]> {
  const units: UnitShadowRecords[] = []
  for (const unitId of unitIds) {
    const unitRecords = await getShadowRecordsInWindow(qx, unitId, from, to)
    units.push({ unitId, records: unitRecords.map(toDiffableShadowRecord) })
  }
  return mergeUnitShadowRecords(units)
}

async function compare(
  qx: QueryExecutor,
  args: CompareGerritShadowArgs,
): Promise<Record<string, unknown>> {
  const integration = await fetchIntegrationById(qx, args.integrationId)
  if (!integration || integration.platform !== PlatformType.GERRIT) {
    throw new Error(`${args.integrationId} is not a live gerrit integration`)
  }

  const units = (
    await listSyncUnitKeysForIntegration(qx, args.integrationId, PlatformType.GERRIT)
  ).filter((unit) => unit.syncName === args.sync)
  const earliestStart = earliestComparableWindowStart(units)
  if (args.from < earliestStart) {
    throw new Error(
      `--from must not be earlier than ${earliestStart.toISOString()}, the initial updatedAfter of the newest ${args.sync} unit`,
    )
  }

  const readFrom = new Date(args.from.getTime() - COMPARISON_EDGE_MARGIN_MS)
  const readTo = new Date(args.to.getTime() + COMPARISON_EDGE_MARGIN_MS)
  const { shadow: shadowRecords, nango: nangoRecords } = keepPairsInWindow(
    {
      shadow: await readShadowRecords(
        qx,
        units.map((unit) => unit.id),
        readFrom,
        readTo,
      ),
      nango: await fetchNangoGerritRecords(args.integrationId, args.model, readFrom),
    },
    args.from,
    args.to,
  )
  const mismatches = diffShadowAgainstNango(
    shadowRecords.map(stripGerritSnapshotFields),
    nangoRecords.map(stripGerritSnapshotFields),
  )

  return {
    integrationId: args.integrationId,
    sync: args.sync,
    from: args.from.toISOString(),
    to: args.to.toISOString(),
    units: units.length,
    shadowRecords: countByType(shadowRecords),
    nangoRecords: countByType(nangoRecords),
    ...summarizeGerritComparison(mismatches, shadowRecords, nangoRecords),
    byType: summarizeGerritComparisonByType(mismatches, shadowRecords, nangoRecords),
  }
}

async function main(): Promise<boolean> {
  let args: CompareGerritShadowArgs
  try {
    args = parseCompareGerritShadowArgs(process.argv.slice(2))
  } catch (err) {
    log.error((err as Error).message)
    log.error(USAGE)
    process.exit(1)
  }

  await initNangoCloudClient()
  const qx = pgpQx(await getDbConnection(READ_DB_CONFIG()))
  const result = await compare(qx, args)
  process.stdout.write(`${JSON.stringify(result, null, 2)}\n`)
  return result.pass === true
}

main()
  .then((passed) => process.exit(passed ? 0 : 1))
  .catch((err) => {
    log.error({ err }, 'gerrit shadow comparison failed')
    process.exit(1)
  })
