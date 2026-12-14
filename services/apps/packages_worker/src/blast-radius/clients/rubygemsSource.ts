import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'

import * as tar from 'tar'

import {
  FETCH_TIMEOUT_MS,
  MAX_EXTRACTED_BYTES,
  MAX_EXTRACTED_FILES,
  createWebDownloadLimiter,
} from './downloadLimits'

// Thrown when no downloadable gem exists for this name/version — the reachability
// stage turns this into a clean "no source" verdict rather than a retry.
export class RubyGemsSourceNotFoundError extends Error {
  constructor(packageName: string, version: string) {
    super(`No downloadable gem for ${packageName}@${version}`)
    this.name = 'RubyGemsSourceNotFoundError'
  }
}

// rubygems.org omits the platform suffix only for the default 'ruby' platform; every
// other platform (java, x86_64-linux, ...) requires it, and some gems/versions are only
// ever published for a non-'ruby' platform.
function gemDownloadUrl(packageName: string, version: string, platform?: string | null): string {
  const suffix = platform && platform !== 'ruby' ? `-${platform}` : ''
  return `https://rubygems.org/downloads/${packageName}-${version}${suffix}.gem`
}

// A .gem is an uncompressed POSIX tar wrapping metadata.gz/data.tar.gz/checksums.yaml.gz —
// the actual source lives one level deeper, inside data.tar.gz, with no wrapper directory.
export async function downloadAndExtractRubyGemsSource(
  packageName: string,
  version: string,
  destDir: string,
  platform?: string | null,
): Promise<void> {
  fs.mkdirSync(destDir, { recursive: true })

  const url = gemDownloadUrl(packageName, version, platform)
  const controller = new AbortController()
  const timeoutHandle = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS)

  const outerDir = fs.mkdtempSync(path.join(os.tmpdir(), 'gemouter-'))

  try {
    let res: Response
    try {
      res = await fetch(url, { signal: controller.signal })
    } catch {
      throw new RubyGemsSourceNotFoundError(packageName, version)
    }
    if (res.status === 404) {
      throw new RubyGemsSourceNotFoundError(packageName, version)
    }
    if (!res.ok || !res.body) {
      throw new Error(`Failed to fetch gem: ${res.status} ${res.statusText}`)
    }

    let outerExtractedFiles = 0
    let outerExtractedBytes = 0
    await tar.extract({
      input: res.body.pipeThrough(createWebDownloadLimiter('Gem download exceeded size limit')),
      cwd: outerDir,
      strict: true,
      filter: (entryPath) => entryPath === 'data.tar.gz',
      onEntry: (entry) => {
        outerExtractedFiles++
        outerExtractedBytes += entry.size
        if (
          outerExtractedFiles > MAX_EXTRACTED_FILES ||
          outerExtractedBytes > MAX_EXTRACTED_BYTES
        ) {
          throw new Error('Gem exceeded size/file limits')
        }
      },
    })

    const dataTarPath = path.join(outerDir, 'data.tar.gz')
    if (!fs.existsSync(dataTarPath)) {
      throw new RubyGemsSourceNotFoundError(packageName, version)
    }

    let innerExtractedFiles = 0
    let innerExtractedBytes = 0
    await tar.extract({
      file: dataTarPath,
      cwd: destDir,
      strict: true,
      onEntry: (entry) => {
        innerExtractedFiles++
        innerExtractedBytes += entry.size
        if (
          innerExtractedFiles > MAX_EXTRACTED_FILES ||
          innerExtractedBytes > MAX_EXTRACTED_BYTES
        ) {
          throw new Error('Gem exceeded size/file limits')
        }
      },
    })
  } finally {
    clearTimeout(timeoutHandle)
    fs.rmSync(outerDir, { recursive: true, force: true })
  }
}
