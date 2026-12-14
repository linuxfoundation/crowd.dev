import * as fs from 'fs'

import * as tar from 'tar'

import {
  FETCH_TIMEOUT_MS,
  MAX_EXTRACTED_BYTES,
  MAX_EXTRACTED_FILES,
  createWebDownloadLimiter,
} from './downloadLimits'

// Downloads an npm tarball and extracts it directly into destDir, stripping
// the package's own top-level `package/` wrapper directory (npm tarballs are
// always wrapped in one). Guards against path traversal since tarball content
// here is third-party (dependent packages), not something we control.
export async function downloadAndExtractTarball(
  tarballUrl: string,
  destDir: string,
): Promise<void> {
  fs.mkdirSync(destDir, { recursive: true })

  const controller = new AbortController()
  const timeoutHandle = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS)

  try {
    const res = await fetch(tarballUrl, { signal: controller.signal })
    if (!res.ok) {
      throw new Error(`Failed to fetch tarball: ${res.status} ${res.statusText}`)
    }
    if (!res.body) {
      throw new Error('No response body from tarball fetch')
    }

    // tar rejects (preservePaths defaults to false) any entry whose path would resolve
    // outside cwd; strict:true makes that a thrown error instead of a silent warn+skip.
    // strip:1 drops the tarball's own `package/` wrapper directly during extraction —
    // npm tarballs are always wrapped in one, so this avoids a second synchronous
    // extract-to-tempdir-then-copy-every-file pass (that pass was the CPU/disk-I/O
    // bottleneck under concurrent load: see blast_radius_load_tests.xlsx Stage 1).
    let extractedBytes = 0
    let extractedFiles = 0
    await tar.extract({
      input: res.body.pipeThrough(createWebDownloadLimiter('Tarball download exceeded size limit')),
      cwd: destDir,
      strict: true,
      strip: 1,
      onEntry: (entry) => {
        extractedFiles++
        extractedBytes += entry.size
        if (extractedFiles > MAX_EXTRACTED_FILES || extractedBytes > MAX_EXTRACTED_BYTES) {
          throw new Error('Tarball extraction exceeded size/file limits')
        }
      },
    })
  } finally {
    clearTimeout(timeoutHandle)
  }
}
