import { beforeEach, describe, expect, it, vi } from 'vitest'

import WebSocketNamespace from './namespace'

const mocks = vi.hoisted(() => ({
  findByToken: vi.fn(),
}))

vi.mock('../../services/auth/authService', () => ({
  default: { findByToken: mocks.findByToken },
}))

vi.mock('../../database/databaseConnection', () => ({
  databaseInit: vi.fn(),
}))

vi.mock('../../database/repositories/sequelizeRepository', () => ({ default: {} }))
vi.mock('../../database/repositories/tenantUserRepository', () => ({ default: {} }))

function authMiddleware() {
  const middlewares: ((socket: unknown, next: (err?: Error) => void) => Promise<void>)[] = []
  const socketIoServer = {
    of: () => ({ use: (fn) => middlewares.push(fn), on: vi.fn() }),
  }
  new WebSocketNamespace(socketIoServer as never, '/user', true)
  return middlewares[1]
}

describe('WebSocketNamespace authentication', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.findByToken.mockResolvedValue({ id: 'user-1' })
  })

  it('reads the token from the handshake auth payload', async () => {
    const socket: { handshake: object; user?: unknown } = {
      handshake: { auth: { token: 'auth-token' }, query: {} },
    }
    const next = vi.fn()

    await authMiddleware()(socket, next)

    expect(mocks.findByToken).toHaveBeenCalledWith('auth-token', socket)
    expect(socket.user).toEqual({ id: 'user-1' })
    expect(next).toHaveBeenCalledWith()
  })

  it('rejects a handshake that carries the token only in the query string', async () => {
    const next = vi.fn()

    await authMiddleware()({ handshake: { auth: {}, query: { token: 'query-token' } } }, next)

    expect(mocks.findByToken).not.toHaveBeenCalled()
    expect(next).toHaveBeenCalledWith(expect.any(Error))
  })
})
