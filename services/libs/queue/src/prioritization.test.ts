import { describe, expect, it, vi } from 'vitest'

import { QueuePriorityLevel } from '@crowd/types'

import { PrioritizedQueueReciever } from './prioritization'

const log = { child: () => log, info: vi.fn(), debug: vi.fn(), trace: vi.fn() }

describe('PrioritizedQueueReciever', () => {
  it("registers the receiver's stop as a shutdown hook when it starts", async () => {
    const hooks: Array<() => Promise<void> | void> = []
    const queue = {
      onShutdown: vi.fn((hook) => hooks.push(hook)),
      init: vi.fn(async () => ''),
      start: vi.fn(async () => undefined),
      stop: vi.fn(),
    }
    const flushed = vi.fn()

    const receiver = new (class extends PrioritizedQueueReciever {
      async processMessage() {
        return undefined
      }

      override async stop() {
        super.stop()
        flushed()
      }
    })(QueuePriorityLevel.NORMAL, queue as never, { name: 'data-sink' } as never, 1, log as never)

    await receiver.start()
    expect(queue.onShutdown).toHaveBeenCalledTimes(1)

    await hooks[0]()

    expect(queue.stop).toHaveBeenCalledTimes(1)
    expect(flushed).toHaveBeenCalledTimes(1)
  })
})
