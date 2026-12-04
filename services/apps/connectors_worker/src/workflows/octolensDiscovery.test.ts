import { beforeEach, describe, expect, it, vi } from 'vitest'

import { octolensDiscovery } from './octolensDiscovery'

const mocks = vi.hoisted(() => ({
  prepareOctolensDiscovery: vi.fn(),
  discoverOctolensWorkspace: vi.fn(),
  finishOctolensDiscovery: vi.fn(),
  runOctolensDiscovery: vi.fn(),
  patched: vi.fn(),
  log: { info: vi.fn(), warn: vi.fn() },
}))

vi.mock('@temporalio/workflow', () => ({
  proxyActivities: () => ({
    prepareOctolensDiscovery: mocks.prepareOctolensDiscovery,
    discoverOctolensWorkspace: mocks.discoverOctolensWorkspace,
    finishOctolensDiscovery: mocks.finishOctolensDiscovery,
    runOctolensDiscovery: mocks.runOctolensDiscovery,
  }),
  patched: mocks.patched,
  log: mocks.log,
  ApplicationFailure: {
    create: ({ message }: { message: string }) => new Error(message),
  },
}))

const ok = (workspace: string, reconciled = true) => ({
  workspace,
  complete: true,
  mappings: 1,
  deactivated: 0,
  reconciled,
})

describe('octolensDiscovery workflow', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.patched.mockReturnValue(true)
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date('2026-12-03T00:10:00Z'))
    mocks.prepareOctolensDiscovery.mockResolvedValue({
      anchorId: 'anchor',
      workspaces: ['cncf', 'lfai', 'octolens-global'],
    })
    mocks.discoverOctolensWorkspace.mockImplementation(async (_a: string, w: string) => ok(w))
  })

  it('replays the single legacy activity for runs started before the patch', async () => {
    mocks.patched.mockReturnValue(false)

    await octolensDiscovery()

    expect(mocks.runOctolensDiscovery).toHaveBeenCalledTimes(1)
    expect(mocks.prepareOctolensDiscovery).not.toHaveBeenCalled()
  })

  it('does nothing past prepare when no workspace is configured', async () => {
    mocks.prepareOctolensDiscovery.mockResolvedValue({ anchorId: null, workspaces: [] })

    await octolensDiscovery()

    expect(mocks.discoverOctolensWorkspace).not.toHaveBeenCalled()
    expect(mocks.finishOctolensDiscovery).not.toHaveBeenCalled()
  })

  it('discovers every workspace in its own activity, starting at a different one each hour', async () => {
    const hour = Math.floor(Date.now() / 3_600_000)

    await octolensDiscovery()

    const order = mocks.discoverOctolensWorkspace.mock.calls.map(([, w]) => w)
    const all = ['cncf', 'lfai', 'octolens-global']
    const start = hour % 3
    expect(order).toEqual([...all.slice(start), ...all.slice(0, start)])
    expect(mocks.finishOctolensDiscovery).toHaveBeenCalledTimes(1)
  })

  it('keeps going past a failing workspace and still soft-deletes once', async () => {
    mocks.discoverOctolensWorkspace.mockImplementation(async (_a: string, w: string) => {
      if (w === 'lfai')
        throw Object.assign(new Error('activity failed'), { cause: new Error('401') })
      return ok(w)
    })

    await octolensDiscovery()

    expect(mocks.discoverOctolensWorkspace).toHaveBeenCalledTimes(3)
    expect(mocks.finishOctolensDiscovery).toHaveBeenCalledTimes(1)
    expect(mocks.log.warn).toHaveBeenCalledWith(
      'octolens discovery: workspace failed, skipping it',
      { workspace: 'lfai', error: '401' },
    )
  })

  it('skips the soft-delete when nothing was reconciled', async () => {
    mocks.discoverOctolensWorkspace.mockImplementation(async (_a: string, w: string) =>
      ok(w, false),
    )

    await octolensDiscovery()

    expect(mocks.finishOctolensDiscovery).not.toHaveBeenCalled()
  })

  it('fails the run when every workspace failed', async () => {
    mocks.discoverOctolensWorkspace.mockRejectedValue(new Error('down'))

    await expect(octolensDiscovery()).rejects.toThrow(
      'octolens discovery failed for every workspace',
    )
    expect(mocks.finishOctolensDiscovery).not.toHaveBeenCalled()
  })
})
