import { describe, expect, it, vi } from 'vitest';

const mocks = vi.hoisted(() => ({
  io: vi.fn(() => ({ connected: false, on: vi.fn(), disconnect: vi.fn() })),
}));

vi.mock('socket.io-client', () => ({ default: mocks.io }));
vi.mock('@/config', () => ({ default: { env: 'production', websocketsUrl: 'https://cdp.test' } }));
vi.mock('@/shared/message/notification', () => ({ ToastStore: {} }));
vi.mock('@/shared/queries/client', () => ({ queryClient: {} }));
vi.mock('@/shared/queries/keys', () => ({ queryKeys: {} }));

describe('connectSocket', () => {
  it('sends the token in the handshake auth payload and not in the query string', async () => {
    const { connectSocket } = await import('./auth.socket');

    connectSocket('user-token', () => null);

    expect(mocks.io).toHaveBeenCalledOnce();
    const [url, options] = mocks.io.mock.calls[0] as unknown as [string, Record<string, unknown>];
    expect(url).not.toContain('user-token');
    expect(options.auth).toEqual({ token: 'user-token' });
    expect(options).not.toHaveProperty('query');
  });
});
