import { afterEach, describe, expect, test, vi } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import type { SnowflakeExportJob } from '@crowd/snowflake'

import { processGithubOrgsJob } from './githubOrgsJob'

const SPDX = 'a0941000002wBz9AAE'

const JOB = {
  id: 42,
  platform: 'pcc-github',
  sourceName: 'itx-github-orgs',
  s3Path: 's3://bucket/pcc-github/itx-github-orgs/2026/12/21/batch_0.parquet',
  exportStartedAt: new Date('2026-12-21T02:00:00Z'),
} as SnowflakeExportJob

function exportOf(rows: Record<string, unknown>[]) {
  return {
    async *streamParquetRows() {
      yield* rows
    },
  }
}

function unreadableExport() {
  return {
    // eslint-disable-next-line require-yield
    async *streamParquetRows(): AsyncGenerator<Record<string, unknown>> {
      throw new Error('file not found')
    },
  }
}

function jobStore() {
  return {
    markCompleted: vi.fn().mockResolvedValue(undefined),
    markFailed: vi.fn().mockResolvedValue(undefined),
    releaseClaim: vi.fn().mockResolvedValue(undefined),
  }
}

function database(select = vi.fn().mockResolvedValue([]), exportFiles = 1) {
  const selectOne = vi.fn().mockResolvedValue({ files: exportFiles, lastFiles: 1 })
  const result = vi.fn().mockResolvedValue(undefined)
  const tx = vi.fn(async (run: (tx: unknown) => Promise<unknown>) =>
    run({ result: vi.fn().mockResolvedValue(undefined) }),
  )
  return { select, selectOne, result, tx } as unknown as QueryExecutor & {
    select: typeof select
    result: typeof result
  }
}

const TUESDAY = new Date('2026-12-29T02:00:00Z')
const MONDAY = new Date('2026-12-28T02:00:00Z')

const SPDX_SEGMENT = '6f5c3c0e-5f0b-4d53-9f0e-2f0c1c1f7a01'

function readySpdxProject() {
  const project = {
    segmentId: SPDX_SEGMENT,
    slug: 'spdx',
    pccProjectId: SPDX,
    status: 'active',
    isLF: true,
    hasInsightsProject: true,
  }
  return vi.fn(async (sql: string) => (sql.includes("type = 'subproject'") ? [project] : []))
}

function readySpdxExport() {
  return exportOf([
    { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX', PROJECT_STATUS: 'Active' },
  ])
}

function spdxConnectedBySync(githubOrgId: string | null = null) {
  const project = {
    segmentId: SPDX_SEGMENT,
    slug: 'spdx',
    pccProjectId: SPDX,
    status: 'active',
    isLF: true,
    hasInsightsProject: true,
  }
  const inCdp = { segmentId: SPDX_SEGMENT, url: 'https://github.com/spdx/tools-java' }
  return vi.fn(async (sql: string) => {
    if (sql.includes("type = 'subproject'")) return [project]
    if (sql.includes('"pccGithubOrgConnections"')) {
      return [{ githubOrg: 'spdx', pccProjectId: SPDX, segmentId: SPDX_SEGMENT, githubOrgId }]
    }
    if (sql.includes('FROM repositories r')) return [inCdp]
    return []
  })
}

function connected() {
  return vi.fn().mockResolvedValue({ outcome: 'onboarded', error: null })
}

function github(
  account: unknown = { id: 1489953, login: 'spdx', isOrganization: true, publicRepos: 12 },
) {
  return vi.fn().mockResolvedValue(account)
}

function githubRepos(repoUrls: string[] = ['https://github.com/spdx/tools-java']) {
  return vi.fn().mockResolvedValue({ repoUrls, exceededLimit: false })
}

afterEach(() => {
  vi.unstubAllEnvs()
})

describe('processGithubOrgsJob', () => {
  test('completes the job with the rows it read and the ones it dropped', async () => {
    const metadataStore = jobStore()
    const s3Service = exportOf([
      { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX },
      { GITHUB_ORG: 'elisa-tech', PROJECT_ID: 'a092M00001IfTnRQAV' },
      { GITHUB_ORG: null, PROJECT_ID: SPDX },
    ])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx: database(),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(metadataStore.markCompleted).toHaveBeenCalledWith(
      JOB.id,
      expect.objectContaining({ transformedCount: 2, skippedCount: 1 }),
    )
    expect(metadataStore.releaseClaim).not.toHaveBeenCalled()
  })

  test('releases the job instead of completing it on a dry run of the sync', async () => {
    const metadataStore = jobStore()
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx: database(),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: true,
    })

    expect(metadataStore.releaseClaim).toHaveBeenCalledWith(JOB.id)
    expect(metadataStore.markCompleted).not.toHaveBeenCalled()
  })

  test('marks the job as failed when the export cannot be read', async () => {
    const metadataStore = jobStore()

    await processGithubOrgsJob(JOB, {
      s3Service: unreadableExport(),
      metadataStore,
      qx: database(),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(metadataStore.markFailed).toHaveBeenCalledWith(
      JOB.id,
      expect.objectContaining({ message: 'file not found' }),
      expect.anything(),
    )
    expect(metadataStore.markCompleted).not.toHaveBeenCalled()
  })

  test('releases the job when the export cannot be read on a dry run of the sync', async () => {
    const metadataStore = jobStore()

    await processGithubOrgsJob(JOB, {
      s3Service: unreadableExport(),
      metadataStore,
      qx: database(),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: true,
    })

    expect(metadataStore.releaseClaim).toHaveBeenCalledWith(JOB.id)
    expect(metadataStore.markFailed).not.toHaveBeenCalled()
  })

  test('checks the orgs against CDP when the step is switched on', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const fetchGithubAccount = github()
    const fetchGithubOrgRepos = githubRepos()
    const qx = database()
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX' }])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx,
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(qx.select).toHaveBeenCalledWith(
      expect.stringContaining('FROM segments'),
      expect.objectContaining({ pccProjectIds: [SPDX] }),
    )
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('asks GitHub about an org whose CDP project is free', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const fetchGithubAccount = github()
    const fetchGithubOrgRepos = githubRepos()
    const spdxProject = {
      segmentId: '6f5c3c0e-5f0b-4d53-9f0e-2f0c1c1f7a01',
      slug: 'spdx',
      pccProjectId: SPDX,
      status: 'active',
      isLF: true,
      hasInsightsProject: true,
    }
    const select = vi.fn(async (sql: string) =>
      sql.includes("type = 'subproject'") ? [spdxProject] : [],
    )
    const s3Service = exportOf([
      { GITHUB_ORG: 'SPDX', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX', PROJECT_STATUS: 'Active' },
    ])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx: database(select),
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(fetchGithubAccount.mock.calls).toEqual([['spdx']])
    expect(fetchGithubOrgRepos.mock.calls).toEqual([['spdx']])
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('completes the job when GitHub does not list the repositories of a ready org', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const fetchGithubOrgRepos = vi.fn().mockRejectedValue(new Error('socket hang up'))
    const select = vi.fn(async (sql: string) =>
      sql.includes("type = 'subproject'")
        ? [
            {
              segmentId: 's1',
              slug: 'spdx',
              pccProjectId: SPDX,
              status: 'active',
              isLF: true,
              hasInsightsProject: true,
            },
          ]
        : [],
    )
    const s3Service = exportOf([
      { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX', PROJECT_STATUS: 'Active' },
    ])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx: database(select),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(fetchGithubOrgRepos).toHaveBeenCalled()
    expect(metadataStore.markCompleted).toHaveBeenCalled()
    expect(metadataStore.markFailed).not.toHaveBeenCalled()
  })

  test('does not ask GitHub about an org that CDP data already settles', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const fetchGithubAccount = github()
    const fetchGithubOrgRepos = githubRepos()
    const s3Service = exportOf([
      { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX', PROJECT_STATUS: 'Active' },
    ])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx: database(),
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(fetchGithubAccount).not.toHaveBeenCalled()
    expect(fetchGithubOrgRepos).not.toHaveBeenCalled()
  })

  test('completes the job when GitHub does not answer', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const fetchGithubAccount = vi.fn().mockRejectedValue(new Error('socket hang up'))
    const fetchGithubOrgRepos = githubRepos()
    const select = vi.fn(async (sql: string) =>
      sql.includes("type = 'subproject'")
        ? [
            {
              segmentId: 's1',
              slug: 'spdx',
              pccProjectId: SPDX,
              status: 'active',
              isLF: true,
              hasInsightsProject: true,
            },
          ]
        : [],
    )
    const s3Service = exportOf([
      { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX', PROJECT_STATUS: 'Active' },
    ])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx: database(select),
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(fetchGithubAccount).toHaveBeenCalled()
    expect(metadataStore.markCompleted).toHaveBeenCalled()
    expect(metadataStore.markFailed).not.toHaveBeenCalled()
  })

  test('leaves CDP alone when the step is switched off', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'off')
    const metadataStore = jobStore()
    const fetchGithubAccount = github()
    const fetchGithubOrgRepos = githubRepos()
    const qx = database()
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx,
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(qx.select).not.toHaveBeenCalled()
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('leaves the checks out when the export came in several files', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const fetchGithubAccount = github()
    const fetchGithubOrgRepos = githubRepos()
    const qx = database(undefined, 2)
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx,
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(qx.select).not.toHaveBeenCalled()
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('marks the job as failed when CDP cannot be read', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const fetchGithubAccount = github()
    const fetchGithubOrgRepos = githubRepos()
    const qx = database(vi.fn().mockRejectedValue(new Error('connection lost')))
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore,
      qx,
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos: vi.fn(),
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(metadataStore.markFailed).toHaveBeenCalledWith(
      JOB.id,
      expect.objectContaining({ message: 'connection lost' }),
      expect.anything(),
    )
    expect(metadataStore.markCompleted).not.toHaveBeenCalled()
  })

  test('connects the repositories of a ready org when the step is on', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const metadataStore = jobStore()
    const connectRepos = connected()
    const qx = database(readySpdxProject())

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore,
      qx,
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos,
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(connectRepos.mock.calls).toEqual([
      [{ segmentId: SPDX_SEGMENT, repoUrls: ['https://github.com/spdx/tools-java'] }],
    ])
    expect(qx.result).toHaveBeenCalledWith(
      expect.stringContaining('"pccGithubOrgConnections"'),
      expect.objectContaining({ githubOrg: 'spdx', githubOrgId: 1489953, segmentId: SPDX_SEGMENT }),
    )
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('connects nothing when the step is on dry-run', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const connectRepos = connected()
    const qx = database(readySpdxProject())

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore,
      qx,
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos,
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(connectRepos).not.toHaveBeenCalled()
    expect(qx.result).not.toHaveBeenCalled()
  })

  test('connects nothing on a dry run of the sync even when the step is on', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const metadataStore = jobStore()
    const connectRepos = connected()
    const qx = database(readySpdxProject())

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore,
      qx,
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos,
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: true,
    })

    expect(connectRepos).not.toHaveBeenCalled()
    expect(qx.result).not.toHaveBeenCalled()
  })

  test('completes the job when the backend refuses a connection', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const metadataStore = jobStore()
    const connectRepos = vi.fn().mockResolvedValue({ outcome: 'error', error: 'repoAlreadyMapped' })
    const qx = database(readySpdxProject())

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore,
      qx,
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos,
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(qx.result).not.toHaveBeenCalled()
    expect(metadataStore.markCompleted).toHaveBeenCalled()
    expect(metadataStore.markFailed).not.toHaveBeenCalled()
  })

  test('connects the ready orgs even when the new repositories cannot be planned', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const metadataStore = jobStore()
    const connectRepos = connected()
    const readyProject = readySpdxProject()
    const select = vi.fn(async (sql: string) => {
      if (sql.includes('"pccGithubOrgConnections"')) throw new Error('connection lost')
      return readyProject(sql)
    })

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore,
      qx: database(select),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos,
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(connectRepos).toHaveBeenCalledTimes(1)
    expect(metadataStore.markFailed).toHaveBeenCalled()
  })

  test.each([
    ['on', [[{ segmentId: SPDX_SEGMENT, repoUrls: ['https://github.com/spdx/new-tool'] }]]],
    ['dry-run', []],
  ])(
    'with the step on %s, handles the new repositories of an org the sync connected',
    async (mode, calls) => {
      vi.stubEnv('PCC_GITHUB_ORG_SYNC', mode)
      const connectRepos = connected()

      await processGithubOrgsJob(JOB, {
        s3Service: readySpdxExport(),
        metadataStore: jobStore(),
        qx: database(spdxConnectedBySync()),
        fetchGithubAccount: github(),
        fetchGithubOrgRepos: githubRepos([
          'https://github.com/spdx/tools-java',
          'https://github.com/spdx/new-tool',
        ]),
        connectRepos,
        sendReport: vi.fn(),
        now: () => TUESDAY,
        dryRun: false,
      })

      expect(connectRepos.mock.calls).toEqual(calls)
    },
  )

  function spdxWithNewTool() {
    return githubRepos(['https://github.com/spdx/tools-java', 'https://github.com/spdx/new-tool'])
  }

  test('adds no repository to a connected org whose login now has another GitHub id', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const connectRepos = connected()

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore: jobStore(),
      qx: database(spdxConnectedBySync('42')),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: spdxWithNewTool(),
      connectRepos,
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(connectRepos).not.toHaveBeenCalled()
  })

  test.each([
    ['on', 1],
    ['dry-run', 0],
  ])(
    'with the step on %s, records the GitHub id of an org connected before ids were kept',
    async (mode, updates) => {
      vi.stubEnv('PCC_GITHUB_ORG_SYNC', mode)
      const qx = database(spdxConnectedBySync(null))

      await processGithubOrgsJob(JOB, {
        s3Service: readySpdxExport(),
        metadataStore: jobStore(),
        qx,
        fetchGithubAccount: github(),
        fetchGithubOrgRepos: spdxWithNewTool(),
        connectRepos: connected(),
        sendReport: vi.fn(),
        now: () => TUESDAY,
        dryRun: false,
      })

      const idUpdates = qx.result.mock.calls.filter(([sql]) =>
        `${sql}`.includes('UPDATE "pccGithubOrgConnections"'),
      )
      expect(idUpdates).toHaveLength(updates)
      if (updates > 0) {
        expect(idUpdates[0][1]).toMatchObject({ githubOrgs: ['spdx'], githubOrgIds: [1489953] })
      }
    },
  )

  test('still connects the new repositories when the GitHub ids cannot be recorded', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const connectRepos = connected()
    const qx = database(spdxConnectedBySync(null))
    qx.result.mockImplementation(async (sql: string) => {
      if (sql.includes('UPDATE "pccGithubOrgConnections"')) throw new Error('connection lost')
    })

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore: jobStore(),
      qx,
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: spdxWithNewTool(),
      connectRepos,
      sendReport: vi.fn(),
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(connectRepos).toHaveBeenCalledTimes(1)
  })

  test('reports on Slack the orgs a run connected', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const sendReport = vi.fn()

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore: jobStore(),
      qx: database(readySpdxProject()),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: connected(),
      sendReport,
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(sendReport).toHaveBeenCalledTimes(1)
    expect(sendReport.mock.calls[0][0]).toMatchObject({
      title: 'PCC sync: GitHub orgs connected',
      text: expect.stringContaining('`spdx` → `spdx` (1 repository)'),
    })
  })

  test('reports the connected orgs even when the new repositories cannot be planned', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const sendReport = vi.fn()
    const readyProject = readySpdxProject()
    const select = vi.fn(async (sql: string) => {
      if (sql.includes('"pccGithubOrgConnections"')) throw new Error('connection lost')
      return readyProject(sql)
    })

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore: jobStore(),
      qx: database(select),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: connected(),
      sendReport,
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(sendReport).toHaveBeenCalledTimes(1)
    expect(sendReport.mock.calls[0][0]).toMatchObject({
      title: 'PCC sync: GitHub orgs connected with failures',
      text: expect.stringContaining('*Orgs with new repositories:* not checked'),
    })
  })

  test.each(['dry-run', 'off'])('sends no report when the step is on %s', async (mode) => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', mode)
    const sendReport = vi.fn()

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore: jobStore(),
      qx: database(readySpdxProject()),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: connected(),
      sendReport,
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(sendReport).not.toHaveBeenCalled()
  })

  test('sends no report when a run with the step on connected nothing', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const sendReport = vi.fn()

    await processGithubOrgsJob(JOB, {
      s3Service: readySpdxExport(),
      metadataStore: jobStore(),
      qx: database(),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: connected(),
      sendReport,
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(sendReport).not.toHaveBeenCalled()
  })

  function sharedSpdxExport() {
    return exportOf([
      {
        GITHUB_ORG: 'spdx',
        PROJECT_ID: SPDX,
        PROJECT_NAME: 'SPDX',
        PROJECT_STATUS: 'Active',
        SHARED: true,
      },
    ])
  }

  test('lists on Monday the orgs that wait for a person', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const sendReport = vi.fn()

    await processGithubOrgsJob(JOB, {
      s3Service: sharedSpdxExport(),
      metadataStore: jobStore(),
      qx: database(readySpdxProject()),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: connected(),
      sendReport,
      now: () => MONDAY,
      dryRun: false,
    })

    expect(sendReport).toHaveBeenCalledTimes(1)
    expect(sendReport.mock.calls[0][0]).toMatchObject({
      title: 'PCC sync: GitHub orgs waiting for a person',
      text: expect.stringContaining('`spdx` → `spdx`'),
    })
  })

  test('sends the list of waiting orgs before the report of the run', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const sendReport = vi.fn()
    const s3Service = exportOf([
      { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX', PROJECT_STATUS: 'Active' },
      {
        GITHUB_ORG: 'ghost',
        PROJECT_ID: 'a092M00001IfTnRQAV',
        PROJECT_NAME: 'ELISA',
        PROJECT_STATUS: 'Active',
        SHARED: true,
      },
    ])
    const projects = [
      {
        segmentId: SPDX_SEGMENT,
        slug: 'spdx',
        pccProjectId: SPDX,
        status: 'active',
        isLF: true,
        hasInsightsProject: true,
      },
      {
        segmentId: '0c2b6a55-7d0e-4c1c-8f43-0b9f6f1d2e02',
        slug: 'elisa',
        pccProjectId: 'a092M00001IfTnRQAV',
        status: 'active',
        isLF: true,
        hasInsightsProject: true,
      },
    ]
    const select = vi.fn(async (sql: string) =>
      sql.includes("type = 'subproject'") ? projects : [],
    )

    await processGithubOrgsJob(JOB, {
      s3Service,
      metadataStore: jobStore(),
      qx: database(select),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: connected(),
      sendReport,
      now: () => MONDAY,
      dryRun: false,
    })

    expect(sendReport.mock.calls.map(([report]) => report.title)).toEqual([
      'PCC sync: GitHub orgs waiting for a person',
      'PCC sync: GitHub orgs connected',
    ])
  })

  test('sends no list of waiting orgs on the other days', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'on')
    const sendReport = vi.fn()

    await processGithubOrgsJob(JOB, {
      s3Service: sharedSpdxExport(),
      metadataStore: jobStore(),
      qx: database(readySpdxProject()),
      fetchGithubAccount: github(),
      fetchGithubOrgRepos: githubRepos(),
      connectRepos: connected(),
      sendReport,
      now: () => TUESDAY,
      dryRun: false,
    })

    expect(sendReport).not.toHaveBeenCalled()
  })

  test.each(['dry-run', 'off'])(
    'sends no list of waiting orgs on Monday when the step is on %s',
    async (mode) => {
      vi.stubEnv('PCC_GITHUB_ORG_SYNC', mode)
      const sendReport = vi.fn()

      await processGithubOrgsJob(JOB, {
        s3Service: sharedSpdxExport(),
        metadataStore: jobStore(),
        qx: database(readySpdxProject()),
        fetchGithubAccount: github(),
        fetchGithubOrgRepos: githubRepos(),
        connectRepos: connected(),
        sendReport,
        now: () => MONDAY,
        dryRun: false,
      })

      expect(sendReport).not.toHaveBeenCalled()
    },
  )
})
