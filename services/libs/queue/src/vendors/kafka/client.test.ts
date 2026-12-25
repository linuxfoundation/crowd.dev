import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { KafkaQueueService, QueueStoppingError } from './client'

vi.mock('./liveness', () => ({ getProcessConsumerLiveness: () => undefined }))

type EachMessage = (payload: { message: { value: Buffer } }) => Promise<void>

const buildLog = () => {
  const log = {
    trace: vi.fn(),
    debug: vi.fn(),
    info: vi.fn(),
    warn: vi.fn(),
    error: vi.fn(),
    child: vi.fn(),
  }
  log.child.mockReturnValue(log)
  return log
}

const buildService = () => {
  const handlers = new Map<string, (event?: unknown) => Promise<void> | void>()
  let eachMessage: EachMessage | undefined
  const consumer = {
    events: {
      GROUP_JOIN: 'group.join',
      REBALANCING: 'rebalancing',
      DISCONNECT: 'disconnect',
      COMMIT_OFFSETS: 'commit.offsets',
      CRASH: 'crash',
    },
    on: vi.fn((event: string, handler) => handlers.set(event, handler)),
    connect: vi.fn(async () => undefined),
    subscribe: vi.fn(async () => undefined),
    commitOffsets: vi.fn(async () => undefined),
    run: vi.fn(async ({ eachMessage: handler }: { eachMessage: EachMessage }) => {
      eachMessage = handler
    }),
    disconnect: vi.fn(async () => {
      await handlers.get('disconnect')?.()
    }),
  }
  const client = { consumer: vi.fn(() => consumer) }
  const log = buildLog()
  const service = new KafkaQueueService(client as never, log as never)

  return {
    service,
    consumer,
    log,
    handlers,
    deliver: (payload: object) =>
      eachMessage?.({ message: { value: Buffer.from(JSON.stringify(payload)) } }),
  }
}

const deferred = () => {
  let resolve: () => void = () => undefined
  const promise = new Promise<void>((r) => {
    resolve = r
  })
  return { promise, resolve }
}

const startQueue = async (
  service: KafkaQueueService,
  processMessage: (data: unknown) => Promise<void>,
  maxConcurrent: number,
) => service.start(processMessage, maxConcurrent, { name: 'stream-topic' } as never)

const signals = ['SIGTERM', 'SIGINT'] as const
let listenersBefore: Record<string, NodeJS.SignalsListener[]> = {}

const removeAddedSignalListeners = () => {
  for (const signal of signals) {
    for (const listener of process.listeners(signal)) {
      if (!listenersBefore[signal].includes(listener)) {
        process.removeListener(signal, listener)
      }
    }
  }
}

const waitUntil = async (condition: () => boolean, timeoutMs = 2000) => {
  const start = Date.now()
  while (!condition() && Date.now() - start < timeoutMs) {
    await new Promise((r) => setTimeout(r, 20))
  }
}

describe('KafkaQueueService drain', () => {
  beforeEach(() => {
    listenersBefore = Object.fromEntries(signals.map((s) => [s, process.listeners(s)]))
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
    removeAddedSignalListeners()
  })

  it('waits for messages in progress before it resolves', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const { service, consumer, deliver } = buildService()
    const job = deferred()
    const processMessage = vi.fn(() => job.promise)
    await startQueue(service, processMessage, 2)

    await deliver({ type: 'process_stream' })
    expect(processMessage).toHaveBeenCalledTimes(1)

    let drained: boolean | undefined
    const draining = service.drain(2000).then((result) => {
      drained = result
    })
    await new Promise((r) => setTimeout(r, 250))
    expect(drained).toBeUndefined()

    job.resolve()
    await draining

    expect(drained).toBe(true)
    expect(consumer.disconnect).toHaveBeenCalledTimes(1)
  })

  it('refuses a message still waiting for a free slot so it is not committed', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const { service, deliver } = buildService()
    const job = deferred()
    const processMessage = vi.fn(() => job.promise)
    await startQueue(service, processMessage, 1)

    await deliver({ type: 'first' })
    const waiting = deliver({ type: 'second' })

    const draining = service.drain(2000)
    await expect(waiting).rejects.toBeInstanceOf(QueueStoppingError)
    expect(processMessage).toHaveBeenCalledTimes(1)

    job.resolve()
    await expect(draining).resolves.toBe(true)
  })

  it('gives up when messages are still in progress at the timeout', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const { service, deliver } = buildService()
    await startQueue(service, () => new Promise<void>(() => undefined), 2)

    await deliver({ type: 'process_stream' })

    await expect(service.drain(300)).resolves.toBe(false)
  })

  it('does not reconnect the consumer it disconnected while stopping', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const { service, consumer, log } = buildService()
    await startQueue(service, async () => undefined, 2)

    await service.drain(300)

    expect(consumer.disconnect).toHaveBeenCalledTimes(1)
    expect(log.info).not.toHaveBeenCalledWith(
      expect.stringContaining('Attempting to reconnect consumer'),
    )
  })

  it('does not reconnect when a reconnect already waiting sees the queue stopping', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const { service, consumer, handlers } = buildService()
    Object.assign(service, { RECONNECT_DELAY: 50 })
    await startQueue(service, async () => undefined, 2)

    void handlers.get('crash')?.({ payload: { error: new Error('broker gone'), restart: true } })
    await service.drain(300)
    await new Promise((r) => setTimeout(r, 150))

    expect(consumer.connect).toHaveBeenCalledTimes(1)
  })
})

describe('KafkaQueueService consumer crash', () => {
  beforeEach(() => {
    listenersBefore = Object.fromEntries(signals.map((s) => [s, process.listeners(s)]))
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
    removeAddedSignalListeners()
  })

  it('exits with an error code only when the library will not restart the consumer', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never)
    const { service, consumer, handlers, deliver } = buildService()
    Object.assign(service, { RECONNECT_DELAY: 20 })
    const job = deferred()
    const hook = vi.fn()
    service.onShutdown(hook)
    await startQueue(service, () => job.promise, 2)
    await deliver({ type: 'process_stream' })
    const crash = (restart: boolean) =>
      handlers.get('crash')?.({ payload: { error: new Error('broker failed'), restart } })

    await crash(true)
    expect(consumer.connect).toHaveBeenCalledTimes(2)
    expect(exit).not.toHaveBeenCalled()

    void crash(false)
    await new Promise((r) => setTimeout(r, 250))
    expect(consumer.disconnect).toHaveBeenCalledTimes(1)
    expect(exit).not.toHaveBeenCalled()

    job.resolve()
    await waitUntil(() => exit.mock.calls.length > 0)

    expect(hook).toHaveBeenCalledTimes(1)
    expect(consumer.connect).toHaveBeenCalledTimes(2)
    expect(exit).toHaveBeenCalledExactlyOnceWith(1)
  })
})

describe('KafkaQueueService shutdown signals', () => {
  beforeEach(() => {
    listenersBefore = Object.fromEntries(signals.map((s) => [s, process.listeners(s)]))
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
    removeAddedSignalListeners()
  })

  it('exits on SIGTERM only after the message in progress finishes', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never)
    const { service, deliver } = buildService()
    const job = deferred()
    await startQueue(service, () => job.promise, 2)
    await deliver({ type: 'process_stream' })

    process.emit('SIGTERM')
    await new Promise((r) => setTimeout(r, 250))
    expect(exit).not.toHaveBeenCalled()

    job.resolve()
    await waitUntil(() => exit.mock.calls.length > 0)

    expect(exit).toHaveBeenCalledWith(0)
  })

  it('registers one listener per signal however often start is called', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const { service } = buildService()

    await startQueue(service, async () => undefined, 2)
    await service.start(async () => undefined, 2, { name: 'other-topic' } as never)

    for (const signal of signals) {
      expect(process.listenerCount(signal)).toBe(listenersBefore[signal].length + 1)
    }
  })

  it('runs shutdown hooks after the drain and exits once they finish', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never)
    const { service } = buildService()
    const flush = deferred()
    const hook = vi.fn(() => flush.promise)
    const failingHook = vi.fn(async () => {
      throw new Error('flush failed')
    })
    service.onShutdown(hook)
    service.onShutdown(failingHook)
    await startQueue(service, async () => undefined, 2)

    process.emit('SIGTERM')
    await waitUntil(() => hook.mock.calls.length > 0)
    await new Promise((r) => setTimeout(r, 100))
    expect(exit).not.toHaveBeenCalled()

    flush.resolve()
    await waitUntil(() => exit.mock.calls.length > 0)

    expect(failingHook).toHaveBeenCalledTimes(1)
    expect(exit).toHaveBeenCalledWith(0)
  })

  it('ignores repeated or mixed signals while the shutdown runs', async () => {
    vi.useFakeTimers({ toFake: ['setInterval'] })
    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never)
    const { service, deliver } = buildService()
    const job = deferred()
    const hook = vi.fn()
    service.onShutdown(hook)
    await startQueue(service, () => job.promise, 2)
    await deliver({ type: 'process_stream' })

    process.emit('SIGTERM')
    process.emit('SIGTERM')
    process.emit('SIGINT')
    await new Promise((r) => setTimeout(r, 150))
    expect(exit).not.toHaveBeenCalled()

    job.resolve()
    await waitUntil(() => exit.mock.calls.length > 0)
    await new Promise((r) => setTimeout(r, 100))

    expect(hook).toHaveBeenCalledTimes(1)
    expect(exit).toHaveBeenCalledTimes(1)
  })
})
