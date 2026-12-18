import { VerificationError } from './errors'
import { ObjectStore, parseS3Uri } from './s3'
import { PACKAGE_COLUMNS, TABLE_TARGETS } from './tables'
import { LedgerRun } from './types'

const PURL_RE = /^pkg:[^/]+\/./

// The package_downloads_daily_*_MV and package_downloaders_daily_landing_MV pipes use the same rule.
export function purlOf(lfxPurl: string | null, lfxRepoDocker: string | null): string {
  return lfxPurl || `pkg:docker/${lfxRepoDocker ?? ''}`
}

export interface PackageCounts {
  purls: number
  downloadsCount: number | null
}

// Reads the package of every row. The target tables have no Scarf package ID, so two packages
// with one purl would be added up there without a trace.
export async function countPackages(store: ObjectStore, run: LedgerRun): Promise<PackageCounts> {
  const { bucket, prefix: key } = parseS3Uri(run.dataUri)
  const { hasDownloadsCount } = TABLE_TARGETS[run.table]
  const columns = hasDownloadsCount ? [...PACKAGE_COLUMNS, 'downloadsCount'] : PACKAGE_COLUMNS

  const packageByPurl = new Map<string, string>()
  const sharedPurls = new Map<string, string>()
  let downloadsCount = 0
  for await (const batch of store.readParquetColumns(bucket, key, columns)) {
    for (let i = 0; i < batch.packageId.length; i++) {
      if (hasDownloadsCount) downloadsCount += Number(batch.downloadsCount[i])
      // The export sorts by package and repeated values are one object from the dictionary, so
      // this skips almost all of the up to 123 million rows of a downloaders file.
      if (i > 0 && PACKAGE_COLUMNS.every((c) => batch[c][i] === batch[c][i - 1])) continue
      const packageId = String(batch.packageId[i])
      const purl = purlOf(toText(batch.lfxPurl[i]), toText(batch.lfxRepoDocker[i]))
      const known = packageByPurl.get(purl)
      if (known === undefined) {
        if (!PURL_RE.test(purl)) {
          throw new VerificationError(`Package ${packageId} has no valid purl: ${purl}`)
        }
        packageByPurl.set(purl, packageId)
      } else if (known !== packageId) {
        sharedPurls.set(purl, `${known} and ${packageId}`)
      }
    }
  }

  const [example] = sharedPurls
  if (example) {
    throw new VerificationError(
      `The file has more than one Scarf package for ${sharedPurls.size} purls, ` +
        `for example ${example[0]}: ${example[1]}`,
    )
  }
  return { purls: packageByPurl.size, downloadsCount: hasDownloadsCount ? downloadsCount : null }
}

function toText(value: unknown): string | null {
  return value === null ? null : String(value)
}
