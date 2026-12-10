import { EventEmitter } from 'events'

import { beforeEach, describe, expect, it, vi } from 'vitest'

import { getOSPSBaselineInsights } from './index'

const mocks = vi.hoisted(() => ({
  spawn: vi.fn(),
  readFile: vi.fn(),
  mkdir: vi.fn(),
  writeFile: vi.fn(),
  rm: vi.fn(),
  existsSync: vi.fn(),
  readFileSync: vi.fn(),
  redisSet: vi.fn(),
}))

vi.mock('child_process', () => ({ spawn: mocks.spawn }))
vi.mock('fs', () => ({ existsSync: mocks.existsSync, readFileSync: mocks.readFileSync }))
vi.mock('@crowd/redis', () => ({
  RedisCache: class {
    set = mocks.redisSet
  },
}))
vi.mock('fs/promises', () => ({
  readFile: mocks.readFile,
  mkdir: mocks.mkdir,
  writeFile: mocks.writeFile,
  rm: mocks.rm,
}))
vi.mock('../main', () => ({
  svc: { log: { info: vi.fn(), warn: vi.fn(), error: vi.fn() } },
}))

const TOKEN = 'ghp_example_token_value'
const RUN_DIRECTORY = /^\/\.privateer\/evaluation_results\/[0-9a-f-]{36}$/

function scannerExitingWith(code: number) {
  return () => {
    const proc = Object.assign(new EventEmitter(), {
      stdout: new EventEmitter(),
      stderr: new EventEmitter(),
    })
    setImmediate(() => proc.emit('close', code))
    return proc
  }
}

describe('getOSPSBaselineInsights', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.readFile.mockResolvedValue('token: "$GITHUB_TOKEN"')
    mocks.mkdir.mockResolvedValue(undefined)
    mocks.rm.mockResolvedValue(undefined)
  })

  it.each([
    'https://github.com/owner/repo;name',
    'https://github.com/owner/repo$(name)',
    'https://github.com/own|er/repo',
    'https://github.com/owner/repo&name',
    "https://github.com/owner/re'po",
  ])('refuses %s without writing files or starting a process', async (repoUrl) => {
    await expect(getOSPSBaselineInsights(repoUrl, TOKEN)).rejects.toMatchObject({
      type: 'InvalidRepositoryUrl',
      nonRetryable: true,
    })

    expect(mocks.writeFile).not.toHaveBeenCalled()
    expect(mocks.spawn).not.toHaveBeenCalled()
  })

  it('keeps the token out of the error and removes the run directory when the config cannot be written', async () => {
    mocks.writeFile.mockRejectedValue(
      Object.assign(new Error('EACCES: permission denied, open'), { code: 'EACCES' }),
    )

    const error = await getOSPSBaselineInsights(
      'https://github.com/linuxfoundation/crowd.dev',
      TOKEN,
    ).catch((err) => err)

    expect(String(error.message)).not.toContain(TOKEN)
    expect(JSON.stringify(error)).not.toContain(TOKEN)
    expect(mocks.spawn).not.toHaveBeenCalled()
    expect(mocks.rm).toHaveBeenCalledWith(expect.stringMatching(RUN_DIRECTORY), {
      recursive: true,
      force: true,
    })
  })

  it('writes each run to its own directory and passes only the config path to the scanner', async () => {
    mocks.writeFile.mockResolvedValue(undefined)
    mocks.spawn.mockImplementation(() => {
      throw new Error('scanner not available in tests')
    })

    await getOSPSBaselineInsights('https://github.com/linuxfoundation/crowd.dev', TOKEN).catch(
      () => undefined,
    )
    await getOSPSBaselineInsights('https://github.com/other-org/crowd.dev', TOKEN).catch(
      () => undefined,
    )

    const [firstConfig, secondConfig] = mocks.writeFile.mock.calls.map(([configPath]) => configPath)
    expect(firstConfig).not.toBe(secondConfig)
    expect(mocks.writeFile).toHaveBeenCalledWith(firstConfig, `token: "${TOKEN}"`, { mode: 0o600 })

    const scannerArgs = mocks.spawn.mock.calls.map(([, args]) => args)
    expect(scannerArgs).toEqual([
      ['run', '--config', firstConfig],
      ['run', '--config', secondConfig],
    ])
    expect(JSON.stringify(scannerArgs)).not.toContain(TOKEN)
  })

  it('reads the report from the run directory, saves it, then removes the directory', async () => {
    mocks.writeFile.mockResolvedValue(undefined)
    mocks.spawn.mockImplementation(scannerExitingWith(0))
    mocks.existsSync.mockReturnValue(true)
    mocks.readFileSync.mockReturnValue('evaluation-suites: []')
    mocks.redisSet.mockResolvedValue(undefined)

    const key = await getOSPSBaselineInsights('https://github.com/linuxfoundation/Crowd.dev', TOKEN)

    const [[runDirectory]] = mocks.rm.mock.calls
    expect(runDirectory).toMatch(RUN_DIRECTORY)
    expect(mocks.readFileSync).toHaveBeenCalledWith(
      `${runDirectory}/crowd.dev/crowd.dev.yaml`,
      'utf8',
    )
    expect(mocks.redisSet).toHaveBeenCalledWith(
      key,
      JSON.stringify({ 'evaluation-suites': [] }),
      60 * 60 * 24,
    )
    expect(mocks.rm.mock.invocationCallOrder[0]).toBeGreaterThan(
      mocks.redisSet.mock.invocationCallOrder[0],
    )
  })

  it('removes the run directory when the scanner fails', async () => {
    mocks.writeFile.mockResolvedValue(undefined)
    mocks.spawn.mockImplementation(scannerExitingWith(2))

    await expect(
      getOSPSBaselineInsights('https://github.com/linuxfoundation/crowd.dev', TOKEN),
    ).rejects.toThrow('Binary exited with code 2')

    expect(mocks.readFileSync).not.toHaveBeenCalled()
    expect(mocks.rm).toHaveBeenCalledWith(expect.stringMatching(RUN_DIRECTORY), {
      recursive: true,
      force: true,
    })
  })
})
