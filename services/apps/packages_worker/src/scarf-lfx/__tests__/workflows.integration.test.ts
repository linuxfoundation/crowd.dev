import { randomUUID } from 'node:crypto'
import { resolve } from 'node:path'

import { ApplicationFailure, Client, Connection } from '@temporalio/client'
import { DefaultLogger, NativeConnection, Runtime, Worker } from '@temporalio/worker'
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest'

import { VERIFICATION_FAILED } from '../errors'
import { LedgerRun, RunKey } from '../types'
import type { discoverScarfLfxRuns, importScarfLfxRun } from '../workflows'

// Integration test: needs a Temporal server, for example `temporal server start-dev`. Skipped
// when its address is missing, like the packages-db suites.
const ADDRESS = process.env.CROWD_TEMPORAL_SERVER_URL

const BIG_FILE_SLOTS = 3

function gate() {
  let open = () => {}
  const opened = new Promise<void>((resolve) => (open = resolve))
  return { open, opened }
}

describe.skipIf(!ADDRESS)('importScarfLfxRun', () => {
  const taskQueue = `scarf-lfx-${randomUUID()}`
  let connection: Connection
  let workerConnection: NativeConnection

  beforeAll(async () => {
    Runtime.install({ logger: new DefaultLogger('WARN') })
    connection = await Connection.connect({ address: ADDRESS })
    workerConnection = await NativeConnection.connect({ address: ADDRESS })
  })

  afterAll(async () => {
    await workerConnection?.close()
    await connection?.close()
  })

  it('finishes and claims imports while big files hold every slot', async () => {
    const checks = gate()
    const firstImport = gate()
    const claimed: string[] = []
    const finished: string[] = []
    const busy = new Set<string>()
    const hold = async (day: string, until: Promise<void>) => {
      busy.add(day)
      await until
      busy.delete(day)
    }

    const worker = await Worker.create({
      connection: workerConnection,
      taskQueue,
      workflowsPath: resolve(__dirname, '../workflows.ts'),
      maxConcurrentActivityTaskExecutions: BIG_FILE_SLOTS,
      activities: {
        scarfLfxClaimRun: async (key: RunKey) => {
          claimed.push(key.day)
          return key
        },
        scarfLfxCheckParquet: async ({ day }: LedgerRun) => {
          if (day !== 'first') await hold(day, checks.opened)
        },
        scarfLfxImportToTinybird: async ({ day }: LedgerRun) => {
          if (day === 'first') await hold(day, firstImport.opened)
          return { datasource: 'totals', jobId: day }
        },
        scarfLfxFinishImport: async ({ day }: LedgerRun) => {
          finished.push(day)
          return {}
        },
      },
    })
    const { workflow } = new Client({ connection })
    const start = (day: string) =>
      workflow.start<typeof importScarfLfxRun>('importScarfLfxRun', {
        taskQueue,
        workflowId: `${taskQueue}-${day}`,
        args: [{ table: 'downloaders', day, exportId: 'export' }],
      })
    const waitFor = (check: () => void) => vi.waitFor(check, { timeout: 5_000, interval: 50 })

    await worker.runUntil(async () => {
      const handles = [await start('first')]
      await waitFor(() => expect([...busy]).toEqual(['first']))
      handles.push(await start('second'), await start('third'))
      await waitFor(() => expect(busy.size).toBe(BIG_FILE_SLOTS))

      try {
        // A claim runs although the three slots are taken.
        handles.push(await start('fourth'))
        await waitFor(() => expect(claimed).toContain('fourth'))

        // The fourth file check takes the slot of the first import, so all are taken again.
        firstImport.open()
        await waitFor(() => expect([...busy].sort()).toEqual(['fourth', 'second', 'third']))
        await waitFor(() => expect(finished).toEqual(['first']))
        expect(busy.size).toBe(BIG_FILE_SLOTS)
      } finally {
        firstImport.open()
        checks.open()
        await Promise.all(handles.map((handle) => handle.result()))
      }
    })
    expect(finished).toHaveLength(4)
  }, 60_000)

  it('fails a run for good only when its data is wrong', async () => {
    const outcomes: string[] = []
    const worker = await Worker.create({
      connection: workerConnection,
      taskQueue,
      workflowsPath: resolve(__dirname, '../workflows.ts'),
      activities: {
        scarfLfxClaimRun: async (key: RunKey) => key,
        scarfLfxCheckParquet: async ({ day }: LedgerRun) => {
          const type = day === 'wrong' ? VERIFICATION_FAILED : 'TIMEOUT'
          throw ApplicationFailure.nonRetryable(`${day} file`, type)
        },
        scarfLfxMarkFailed: async (_: LedgerRun, error: string) => {
          outcomes.push(`failed: ${error}`)
        },
        scarfLfxRetryLater: async (_: LedgerRun, error: string) => {
          outcomes.push(`retry later: ${error}`)
        },
      },
    })
    const { workflow } = new Client({ connection })

    await worker.runUntil(async () => {
      for (const day of ['wrong', 'slow']) {
        const run = workflow.execute<typeof importScarfLfxRun>('importScarfLfxRun', {
          taskQueue,
          workflowId: `${taskQueue}-${day}`,
          args: [{ table: 'totals', day, exportId: 'export' }],
        })
        await expect(run).rejects.toThrow()
      }
    })
    expect(outcomes).toEqual(['failed: wrong file', 'retry later: slow file'])
  }, 60_000)

  it('ignores the fullScan input of an older schedule', async () => {
    const calls: unknown[][] = []
    const worker = await Worker.create({
      connection: workerConnection,
      taskQueue,
      workflowsPath: resolve(__dirname, '../workflows.ts'),
      activities: {
        scarfLfxDiscoverRuns: async (...args: unknown[]) => {
          calls.push(args)
          return []
        },
      },
    })
    const { workflow } = new Client({ connection })

    await worker.runUntil(
      workflow.execute<typeof discoverScarfLfxRuns>('discoverScarfLfxRuns', {
        taskQueue,
        workflowId: `${taskQueue}-discovery`,
        args: [{ fullScan: true }] as unknown as [],
      }),
    )
    expect(calls).toEqual([[]])
  }, 60_000)
})
