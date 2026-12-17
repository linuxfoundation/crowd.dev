import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'
import { Readable } from 'stream'

import * as tar from 'tar'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { downloadAndExtractTarball } from '../npmTarball'

vi.mock('../downloadLimits', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../downloadLimits')>()
  return { ...actual, MAX_EXTRACTED_FILES: 5 }
})

const TARBALL_URL = 'https://registry.npmjs.org/left-pad/-/left-pad-1.3.0.tgz'

async function buildFixtureTarball(files: Record<string, string>): Promise<Buffer> {
  const workDir = fs.mkdtempSync(path.join(os.tmpdir(), 'npmtarball-'))
  try {
    for (const [relPath, content] of Object.entries(files)) {
      const full = path.join(workDir, 'package', relPath)
      fs.mkdirSync(path.dirname(full), { recursive: true })
      fs.writeFileSync(full, content)
    }

    const tarPath = path.join(workDir, 'fixture.tgz')
    await tar.create({ gzip: true, cwd: workDir, file: tarPath }, ['package'])
    return fs.readFileSync(tarPath)
  } finally {
    fs.rmSync(workDir, { recursive: true, force: true })
  }
}

function mockFetchOnce(body: Buffer): void {
  vi.stubGlobal(
    'fetch',
    vi.fn().mockResolvedValue({
      status: 200,
      ok: true,
      statusText: 'OK',
      body: Readable.toWeb(Readable.from(body)),
    }),
  )
}

describe('downloadAndExtractTarball', () => {
  let destDir: string

  beforeEach(() => {
    destDir = fs.mkdtempSync(path.join(os.tmpdir(), 'npmdest-'))
  })

  afterEach(() => {
    fs.rmSync(destDir, { recursive: true, force: true })
    vi.unstubAllGlobals()
  })

  it('extracts the package contents to destDir root, without the package/ wrapper', async () => {
    mockFetchOnce(
      await buildFixtureTarball({ 'index.js': 'module.exports = 1', 'lib/util.js': 'x' }),
    )

    await downloadAndExtractTarball(TARBALL_URL, destDir)

    expect(fs.readFileSync(path.join(destDir, 'index.js'), 'utf8')).toBe('module.exports = 1')
    expect(fs.readFileSync(path.join(destDir, 'lib/util.js'), 'utf8')).toBe('x')
    expect(fs.existsSync(path.join(destDir, 'package'))).toBe(false)
  })

  it('rejects instead of silently truncating when the file count exceeds the limit', async () => {
    const files: Record<string, string> = {}
    for (let i = 0; i < 7; i++) files[`lib/file${i}.js`] = `// ${i}`
    mockFetchOnce(await buildFixtureTarball(files))

    await expect(downloadAndExtractTarball(TARBALL_URL, destDir)).rejects.toThrow(
      'Tarball extraction exceeded size/file limits',
    )
  })

  it('rejects an entry whose path escapes destDir', async () => {
    const archive = tar.create({ preservePaths: true }, [
      new tar.WriteEntry({ path: 'package/index.js' }, '1'),
      new tar.WriteEntry({ path: 'package/../../outside.js' }, '2'),
    ])
    mockFetchOnce(Buffer.from(await new Response(archive).arrayBuffer()))

    await expect(downloadAndExtractTarball(TARBALL_URL, destDir)).rejects.toMatchObject({
      tarCode: 'TAR_ENTRY_ERROR',
    })
    expect(fs.existsSync(path.join(destDir, '..', 'outside.js'))).toBe(false)
  })
})
