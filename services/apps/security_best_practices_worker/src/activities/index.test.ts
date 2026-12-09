import { beforeEach, describe, expect, it, vi } from 'vitest'

import { getOSPSBaselineInsights } from './index'

const mocks = vi.hoisted(() => ({
  spawn: vi.fn(),
  readFile: vi.fn(),
  mkdir: vi.fn(),
  writeFile: vi.fn(),
  rm: vi.fn(),
}))

vi.mock('child_process', () => ({ spawn: mocks.spawn }))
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
    expect(mocks.rm).toHaveBeenCalledWith(
      expect.stringMatching(/^\/\.privateer\/evaluation_results\/[0-9a-f-]{36}$/),
      { recursive: true, force: true },
    )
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
})
