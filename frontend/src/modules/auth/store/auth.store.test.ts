import { createPinia, setActivePinia } from 'pinia';
import { afterEach, describe, expect, it, vi } from 'vitest';

const storage = vi.hoisted(() => new Map<string, string>());
const mocks = vi.hoisted(() => ({
  auth0Logout: vi.fn<() => Promise<string>>(),
}));

vi.mock('@/config', () => ({ default: {}, isProduction: false, isStaging: false }));
vi.mock('@/modules/auth/services/auth0.service', () => ({
  Auth0Service: { logout: mocks.auth0Logout },
}));
vi.mock('@/modules/auth/services/auth.api.service', () => ({ AuthApiService: {} }));
vi.mock('@/modules/auth/auth.socket', () => ({ disconnectSocket: vi.fn() }));
vi.mock('@/shared/error/errors', () => ({ default: {} }));
vi.mock('@/shared/modules/monitoring/identify', () => ({ default: vi.fn() }));
vi.mock('@/shared/modules/monitoring/useSessionTracking', () => ({ default: vi.fn() }));
vi.mock('@/utils/datadog/rum', () => ({ setRumUser: vi.fn() }));
vi.mock('@/utils/intercom', () => ({ boot: vi.fn(), shutdown: vi.fn() }));

describe('useAuthStore logout', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('removes the stored token before the Auth0 logout and waits for that logout', async () => {
    vi.stubGlobal('localStorage', {
      getItem: (key: string) => storage.get(key) ?? null,
      setItem: (key: string, value: string) => storage.set(key, value),
      removeItem: (key: string) => storage.delete(key),
    });
    const { AuthService } = await import('@/modules/auth/services/auth.service');
    const { useAuthStore } = await import('./auth.store');
    setActivePinia(createPinia());
    AuthService.setToken('user-token');
    let tokenAtAuth0Logout: string | null = 'not called';
    mocks.auth0Logout.mockImplementation(() => {
      tokenAtAuth0Logout = AuthService.getToken();
      return Promise.resolve('auth0-result');
    });

    const result = await useAuthStore().logout();

    expect(mocks.auth0Logout).toHaveBeenCalledOnce();
    expect(tokenAtAuth0Logout).toBeNull();
    expect(result).toBe('auth0-result');
  });
});
