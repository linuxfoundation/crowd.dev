import { Server, createServer } from 'node:http'
import { AddressInfo } from 'node:net'

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { TinybirdClient } from './tinybirdClient'

describe('TinybirdClient jobs', () => {
  let server: Server
  let client: TinybirdClient
  let jobs: Record<string, { id: string; status: string }>

  beforeEach(async () => {
    jobs = {}
    server = createServer((req, res) => {
      if (req.url?.includes('stalled')) return
      const job = jobs[req.url?.replace('/v0/jobs/', '') ?? '']
      res.writeHead(job ? 200 : 404, { 'content-type': 'application/json' })
      res.end(JSON.stringify(job ?? { error: 'not found' }))
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const { port } = server.address() as AddressInfo
    vi.stubEnv('CROWD_TINYBIRD_BASE_URL', `http://127.0.0.1:${port}`)
    client = new TinybirdClient('test-token')
  })

  afterEach(async () => {
    vi.unstubAllEnvs()
    server.closeAllConnections()
    await new Promise((resolve) => server.close(resolve))
  })

  it('returns a job by its ID and null for a job Tinybird does not know', async () => {
    jobs['job-1'] = { id: 'job-1', status: 'working' }

    expect(await client.getJob('job-1')).toEqual({ id: 'job-1', status: 'working' })
    expect(await client.getJob('job-2')).toBeNull()
  })

  it('stops waiting as soon as the job is cancelled', async () => {
    jobs['job-1'] = { id: 'job-1', status: 'cancelled' }

    await expect(client.waitForJobCompletion('job-1', 10, 5_000)).rejects.toThrow(
      'Tinybird job job-1 was cancelled',
    )
  })

  it('ends a request Tinybird never answers once the timeout passes', async () => {
    const bounded = new TinybirdClient('test-token', { timeoutMs: 50 })

    await expect(bounded.getJob('stalled')).rejects.toThrow('timeout of 50ms exceeded')
    await expect(
      bounded.importDatasourceFromUrl('stalled', 'https://s3.test/data.parquet', {
        mode: 'append',
      }),
    ).rejects.toThrow('timeout of 50ms exceeded')
    await expect(bounded.waitForJobCompletion('stalled', 10, 300)).rejects.toThrow(
      'Timeout waiting for job stalled to complete after 300ms',
    )
  })
})
